"""Структурный JSON-лог в stdout."""

from __future__ import annotations

import logging
import sys
from collections.abc import MutableMapping
from datetime import UTC, datetime
from typing import Any, TextIO

import structlog

SERVICE = "daas-analyzer"

_LEVELS = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warn": logging.WARNING,
    "error": logging.ERROR,
}


def rfc3339_nano(moment: datetime | None = None) -> str:
    """UTC-время в RFC3339Nano: доля секунды без хвостовых нулей."""

    if moment is None:
        current = datetime.now(UTC)
    else:
        if moment.tzinfo is None:
            raise ValueError("нужна временная зона")
        current = moment.astimezone(UTC)
    text = current.strftime("%Y-%m-%dT%H:%M:%S")
    nanos = current.microsecond * 1000
    if nanos == 0:
        return f"{text}Z"
    return f"{text}.{f'{nanos:09d}'.rstrip('0')}Z"


class _FlushLogger:
    """Пишет строку в поток и сбрасывает буфер."""

    def __init__(self, stream: TextIO) -> None:
        self._stream = stream

    def msg(self, message: str) -> None:
        print(message, file=self._stream, flush=True)

    log = debug = info = warning = warn = error = fatal = exception = critical = msg


class _Factory:
    """Поток None значит текущий sys.stdout на момент записи."""

    def __init__(self, stream: TextIO | None) -> None:
        self._stream = stream

    def __call__(self, *args: object) -> _FlushLogger:
        return _FlushLogger(sys.stdout if self._stream is None else self._stream)


def _event(
    logger: Any,
    method: str,
    event_dict: MutableMapping[str, Any],
) -> dict[str, Any]:
    msg = event_dict.pop("event")
    level = "warn" if method == "warning" else method
    ordered: dict[str, Any] = {
        "ts": rfc3339_nano(),
        "level": level,
        "service": SERVICE,
        "msg": msg,
    }
    ordered.update(event_dict)
    return ordered


def configure_logging(level: str, stream: TextIO | None = None) -> None:
    """Включает JSON-лог нужного уровня. Повторный вызов заменяет настройку.

    Без явного потока запись идет в sys.stdout в момент вызова, а не в объект,
    который был stdout при настройке.
    """

    structlog.reset_defaults()
    structlog.configure(
        processors=[
            _event,
            structlog.processors.JSONRenderer(ensure_ascii=False),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(_LEVELS[level]),
        logger_factory=_Factory(stream),
        cache_logger_on_first_use=False,
    )


class Logger:
    """Узкий фасад, чтобы вызовы журнала были типизированы."""

    def __init__(self, wrapped: Any) -> None:
        self._wrapped = wrapped

    def debug(self, msg: str, **fields: object) -> None:
        self._wrapped.debug(msg, **fields)

    def info(self, msg: str, **fields: object) -> None:
        self._wrapped.info(msg, **fields)

    def warning(self, msg: str, **fields: object) -> None:
        self._wrapped.warning(msg, **fields)

    def error(self, msg: str, **fields: object) -> None:
        self._wrapped.error(msg, **fields)


def get_logger() -> Logger:
    return Logger(structlog.get_logger())
