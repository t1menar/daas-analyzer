"""Потребитель q.init. Ack после чекпоинта, heartbeat, без своего reaper."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

from daas_analyzer.config import Settings
from daas_analyzer.db.repo import DatabaseUnreachable
from daas_analyzer.domain.errors import AnalyzerError, FailureOutcome
from daas_analyzer.domain.models import InitMessage, JobClaim, ServiceGitTarget
from daas_analyzer.domain.outcome import ACTIVE
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import get_logger
from daas_analyzer.mq.messages import InvalidInitMessage, parse_init_message

_RETRY_SEC = 5.0


class Ackable(Protocol):
    """Доставка брокера. Подтверждение одно."""

    body: bytes

    def ack(self) -> None:
        """Подтверждает сообщение."""


class JobStore(Protocol):
    """Порт Postgres. Реализация не обязана быть памятью."""

    def begin(
        self,
        job_id: str,
        now: datetime,
        *,
        service_id: str,
        tenant_id: str,
        kind: str,
    ) -> JobClaim: ...

    def job_status(self, job_id: str) -> str: ...

    def write_heartbeat(self, job_id: str, now: datetime) -> bool: ...

    def mark_waiting_llm(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        step_code: str,
        now: datetime,
    ) -> bool: ...

    def step_status(self, job_id: str, step_code: str) -> str | None: ...

    def resume_if_waiting(self, job_id: str, now: datetime) -> bool: ...

    def settle(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        routing_key: str,
        payload: Mapping[str, Any],
        error: AnalyzerError,
        max_attempts: int,
        now: datetime,
    ) -> FailureOutcome | None: ...

    def load_service(self, service_id: str) -> ServiceGitTarget | None: ...


InitWork = Callable[[InitMessage, Any], None]


class QosChannel(Protocol):
    def basic_qos(self, prefetch_count: int) -> None: ...

    def basic_consume(
        self,
        queue: str,
        on_message_callback: Callable[..., None],
        auto_ack: bool,
    ) -> None: ...


class InitSession:
    """Контекст одного сообщения. Шаги спрашивают отмену и ожидание модели."""

    def __init__(
        self,
        message: InitMessage,
        store: JobStore,
        settings: Settings,
        clock: Callable[[], datetime],
    ) -> None:
        self.message = message
        self.acked = False
        self.attempt = message.attempt
        self._store = store
        self._settings = settings
        self._clock = clock

    def cancelled(self) -> bool:
        return self._store.job_status(self.message.job_id) == "cancelled"

    def enter_waiting_llm(self, step_code: str) -> None:
        """В bridge ставит waiting_llm до ответа. Уже succeeded шаг не трогает."""

        if self._settings.llm_provider != "bridge":
            return
        if self.cancelled():
            return
        wrote = self._store.mark_waiting_llm(
            job_id=self.message.job_id,
            service_id=self.message.service_id,
            tenant_id=self.message.tenant_id,
            kind=self.message.kind,
            step_code=step_code,
            now=self._clock(),
        )
        if wrote:
            get_logger().info(
                "Ожидание модели",
                event_type="job_waiting_llm",
                job_id=self.message.job_id,
                step=step_code,
            )

    def load_service(self) -> ServiceGitTarget | None:
        return self._store.load_service(self.message.service_id)


class _Heartbeats:
    def __init__(self, tick: Callable[[str], bool], interval: float) -> None:
        self._tick = tick
        self._interval = interval
        self._stops: dict[str, threading.Event] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._guard = threading.Lock()

    def start(self, job_id: str) -> None:
        stop = threading.Event()
        thread = threading.Thread(
            target=self._loop,
            args=(job_id, stop),
            name=f"heartbeat-{job_id}",
            daemon=True,
        )
        with self._guard:
            self._stops[job_id] = stop
            self._threads[job_id] = thread
        thread.start()

    def _loop(self, job_id: str, stop: threading.Event) -> None:
        while not stop.wait(self._interval):
            if not self._tick(job_id):
                return

    def stop(self, job_id: str) -> None:
        with self._guard:
            stop = self._stops.pop(job_id, None)
            thread = self._threads.pop(job_id, None)
        if stop is not None:
            stop.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2)

    def stop_all(self) -> None:
        with self._guard:
            job_ids = list(self._stops)
        for job_id in job_ids:
            self.stop(job_id)


class _AmqpDelivery:
    def __init__(self, channel: Any, tag: int, body: bytes) -> None:
        self.body = body
        self._channel = channel
        self._tag = tag
        self._acked = False

    def ack(self) -> None:
        if self._acked:
            return
        self._acked = True
        self._channel.basic_ack(delivery_tag=self._tag)


class InitConsumer:
    """Читает q.init, подтверждает после running и сам пишет исход ошибки."""

    def __init__(
        self,
        store: JobStore,
        settings: Settings,
        work: InitWork,
        *,
        llm: LlmClient | None = None,
        clock: Callable[[], datetime] | None = None,
        heartbeat_sec: float | None = None,
    ) -> None:
        self._store = store
        self._settings = settings
        self._work = work
        self._llm = llm
        self._clock = clock
        interval = float(settings.job_heartbeat_sec if heartbeat_sec is None else heartbeat_sec)
        self._beats = _Heartbeats(self.beat_once, interval)
        self._stopped = threading.Event()
        self._session: InitSession | None = None

    def handle(self, delivery: Ackable) -> None:
        try:
            message = parse_init_message(delivery.body)
        except InvalidInitMessage:
            get_logger().error("Сообщение init не разобрано", event_type="mq_rejected")
            return
        now = self._now()
        try:
            claim = self._store.begin(
                message.job_id,
                now,
                service_id=message.service_id,
                tenant_id=message.tenant_id,
                kind=message.kind,
            )
        except DatabaseUnreachable:
            get_logger().error("Не удалось подключиться к базе", event_type="mq_down")
            return
        except Exception:
            get_logger().error("Не удалось взять job", event_type="mq_down", job_id=message.job_id)
            return
        if not claim.ack:
            return
        delivery.ack()
        if not claim.run:
            get_logger().info(
                "Сообщение init подтверждено без шагов",
                event_type="job_ack",
                job_id=message.job_id,
                status=claim.status,
            )
            return
        session = InitSession(message, self._store, self._settings, self._now)
        session.acked = True
        session.attempt = claim.attempt
        self._session = session
        self._arm_bridge()
        self._beats.start(message.job_id)
        try:
            self._work(message, session)
        except AnalyzerError as exc:
            self._fail(message, exc)
        except Exception:
            get_logger().error(
                "Необработанная ошибка init",
                event_type="job_unhandled",
                job_id=message.job_id,
            )
            self._fail(message, AnalyzerError("UNHANDLED", "Необработанная ошибка шага"))
        finally:
            self._disarm_bridge()
            self._session = None
            if self._store.job_status(message.job_id) not in ACTIVE:
                self._beats.stop(message.job_id)

    def write_heartbeat_if_active(self, job_id: str) -> bool:
        """Пишет heartbeat только для running и waiting_llm."""

        if self._store.job_status(job_id) not in ACTIVE:
            return False
        return self._store.write_heartbeat(job_id, self._now())

    def beat_once(self, job_id: str) -> bool:
        """Один тик цикла. Ошибка базы не останавливает цикл и не пишет текст исключения."""

        try:
            return self.write_heartbeat_if_active(job_id)
        except Exception:
            get_logger().error(
                "Heartbeat не записан",
                event_type="heartbeat_failed",
                job_id=job_id,
            )
            return True

    def stop(self) -> None:
        self._stopped.set()
        self._beats.stop_all()

    def serve(
        self,
        *,
        connect: Callable[[], Any] | None = None,
        pause: Callable[[float], None] | None = None,
    ) -> None:
        """Слушает q.init. Обрыв соединения повторяется без URL в журнале."""

        connector = connect if connect is not None else self._connect
        while not self._stopped.is_set():
            connection: Any = None
            try:
                connection = connector()
                channel = connection.channel()
                bind_init_queue(
                    channel,
                    self._settings.rabbit_prefetch_llm,
                    self._on_amqp,
                )
                channel.start_consuming()
            except Exception:
                get_logger().error(
                    "Потребитель очереди init остановился",
                    event_type="mq_down",
                    code="UNHANDLED",
                )
                if self._stopped.is_set():
                    return
                if pause is None:
                    time.sleep(_RETRY_SEC)
                else:
                    pause(_RETRY_SEC)
            finally:
                if connection is not None:
                    try:
                        connection.close()
                    except Exception:
                        get_logger().error(
                            "Соединение очереди не закрылось",
                            event_type="mq_down",
                        )

    def _connect(self) -> Any:
        return connect_rabbit(self._settings.rabbitmq_url, self._settings.rabbit_heartbeat_sec)

    def _on_amqp(self, channel: Any, method: Any, _properties: Any, body: bytes) -> None:
        self.handle(_AmqpDelivery(channel, int(method.delivery_tag), body))

    def _arm_bridge(self) -> None:
        if self._llm is None or self._settings.llm_provider != "bridge":
            return
        self._llm.set_bridge_wait(self._on_bridge_wait, self._on_bridge_resume)

    def _disarm_bridge(self) -> None:
        if self._llm is None:
            return
        self._llm.set_bridge_wait(None, None)

    def _on_bridge_wait(self, step_code: str) -> None:
        if self._session is not None:
            self._session.enter_waiting_llm(step_code)

    def _on_bridge_resume(self) -> None:
        session = self._session
        if session is None or session.cancelled():
            return
        self._store.resume_if_waiting(session.message.job_id, self._now())

    def _fail(self, message: InitMessage, error: AnalyzerError) -> None:
        if self._store.job_status(message.job_id) == "cancelled":
            get_logger().info(
                "Отменённый job не перезаписывается",
                event_type="job_cancelled",
                job_id=message.job_id,
            )
            return
        outcome = self._store.settle(
            job_id=message.job_id,
            service_id=message.service_id,
            tenant_id=message.tenant_id,
            kind=message.kind,
            routing_key="job.init",
            payload=message.payload(),
            error=error,
            max_attempts=self._settings.job_max_attempts,
            now=self._now(),
        )
        if outcome is None:
            return
        get_logger().info(
            "Ошибка init записана",
            event_type="job_settled",
            job_id=message.job_id,
            code=outcome.error_code,
            status=outcome.status,
            attempt=outcome.attempt,
        )

    def _now(self) -> datetime:
        if self._clock is None:
            return datetime.now(UTC)
        return self._clock()


def bind_init_queue(
    channel: QosChannel,
    prefetch: int,
    callback: Callable[..., None],
) -> None:
    """prefetch 1 и ручной ack. Очередь объявляет infra, не воркер."""

    channel.basic_qos(prefetch_count=prefetch)
    channel.basic_consume(queue="q.init", on_message_callback=callback, auto_ack=False)


def connect_rabbit(url: str, heartbeat: int) -> Any:
    """Соединение с брокером. URL в журнал не пишется."""

    import pika

    params = pika.URLParameters(url)
    params.heartbeat = heartbeat
    params.socket_timeout = 1.0
    params.blocked_connection_timeout = 1.0
    params.connection_attempts = 1
    params.retry_delay = 0
    return pika.BlockingConnection(params)
