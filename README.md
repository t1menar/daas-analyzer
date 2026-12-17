# daas-analyzer

Сервис Documentation as a Service на Python 3.12. Он инициализирует и обновляет документацию репозитория, считает эмбеддинги и пишет индекс в Qdrant.

Сейчас работают каркас процесса, потребитель очереди `q.init`, клиент LLM с повторами и fallback, локальный расчёт детерминированных эмбеддингов, подготовка git, экстракторы tree-sitter для шести языков, разбор OpenAPI, proto и AsyncAPI, чекпоинты шагов init, шаги `project_map`, `modules`, `api`, `integrations`, `documentation` и `chunks`, triage обновления, а также запись точек в Qdrant.

## Слои

```text
mq handler -> pipeline use case -> repository / llm client / git / qdrant
```

Handler разбирает сообщение очереди и вызывает один use case. Use case не знает про SQL и JSON транспорта. Доменная модель не импортирует `asyncpg`, `httpx` и клиент Qdrant.

| Каталог | Роль |
| --- | --- |
| `src/daas_analyzer/domain` | модели и ошибки |
| `src/daas_analyzer/mq` | потребитель очереди `q.init`: ack, heartbeat, outbox |
| `src/daas_analyzer/pipelines` | init, update, diagnose, triage и шаги `project_map`, `modules`, `api`, `integrations`, `documentation`, `chunks` |
| `src/daas_analyzer/db` | проверка `schema_migrations`, чекпоинты `job_step`, описание, стек, операции API, паспорт интеграций, разделы и чанки |
| `src/daas_analyzer/llm` | клиент модели и детерминированные эмбеддинги |
| `src/daas_analyzer/git` | клон, ветка, archived и учётные данные |
| `src/daas_analyzer/parsers` | tree-sitter и контракты исходников |
| `src/daas_analyzer/indexing` | запись в Qdrant |
| `src/daas_analyzer/prompts` | тексты промптов, побайтно как в спеке |
| `src/daas_analyzer/skills` | правила анализа |
| `src/daas_analyzer/config.py` | переменные окружения |
| `src/daas_analyzer/log.py` | структурный JSON-лог |

## Что делает процесс

На старте настройки читаются только из переменных окружения. Файла конфигурации нет. Если обязательная переменная отсутствует или не разбирается, процесс пишет одну JSON-строку с кодом `CONFIG_INVALID` и выходит с кодом 1. Значение ключа, токена и DSN в лог не попадает.

Дальше процесс проверяет, что в PostgreSQL есть таблица `schema_migrations`. Если таблицы нет, лог содержит `MIGRATIONS_MISSING` и код выхода не 0. Если база недоступна, лог говорит об этом без строки подключения.

После проверки процесс слушает `GET /healthz` на порту `8093` и отвечает `200` с телом `ok`. Другие пути, включая `GET /readyz`, получают `404`. Живость не проверяет зависимости: их проверяет старт. В фоне поднимается потребитель очереди `q.init`.

## Потребитель очереди init

Сообщение `job.init` совпадает со схемой AsyncAPI `InitJob` в `docs/contracts/asyncapi/daas-rabbitmq.yaml` тега `spec-v1.1`: `job_id`, `service_id`, `tenant_id`, `kind=init`, `attempt` от 1 до 5, `trace_id`. Лишних полей нет. Prefetch очереди равен `DAAS_RABBIT_PREFETCH_LLM` (дефолт 1). Подтверждение ручное. Очередь объявляет infra, процесс ее не создает.

Порядок воркера совпадает с ADR-0028:

1. В одной транзакции job из `queued` становится `running`. Пишутся `heartbeat_at`, `started_at` и SSE `job.started` (`state=published`, без exchange). Если статус уже `cancelled`, `succeeded` или `failed`, сообщение подтверждается, heartbeat и outbox не пишутся, шаги не идут.
2. Сообщение RabbitMQ подтверждается только после этой транзакции.
3. Пока статус `running` или `waiting_llm`, heartbeat обновляется каждые `DAAS_JOB_HEARTBEAT_SEC` (дефолт 15 с). Для любого другого статуса запись не делается. Анализатор не содержит reaper: повтор зависшего job делает daas-core.
4. Перед каждым следующим шагом читается статус. `cancelled` останавливает работу. Статус отмены не перезаписывается, outbox ошибки не создается.
5. Дальше идет подготовка git. Ответ core не `200` не начинает clone и не подставляет `DAAS_GIT_DEPLOY_TOKEN`, даже если переменная задана. `500` `TOKEN_DECRYPT_FAILED`, таймаут и обрыв это временный `GIT_CREDENTIAL`. `404` это постоянный `GIT_CREDENTIAL`.
6. После ack временная ошибка при attempt меньше 5 пишет job `queued`, увеличивает attempt на 1 и добавляет две строки outbox: брокер `exchange=daas.retry`, `routing_key=job.init`, пауза 10000, 30000, 120000 или 600000 мс перед попытками 2, 3, 4 и 5, плюс SSE `job.queued`. Постоянная ошибка и пятая временная пишут `failed` без роста attempt, брокер `daas.dlx` / `dlq.job` (схема `DlqEnvelope`) и SSE `job.failed`.
7. Таймаут git при attempt 1 возвращает job через `daas.retry`. `GIT_AUTH` сразу падает в DLQ.
8. В режиме `bridge` перед HTTP chat статус становится `waiting_llm`, heartbeat обновляется, строка шага остается не `succeeded`. Сообщение к этому моменту уже подтверждено. После ответа статус снова `running`, если job не отменен.
9. Вектор эмбеддинга не длины 1024 дает `failed` и `EMBEDDING_DIM_MISMATCH`, attempt не растет. Исключение без кода из таблицы ошибок дает `UNHANDLED` и `daas.retry`. Текст исключения в outbox не копируется.

Каталог `/tmp/daas/{job_id}` удаляется в `finally`. Успешный git сам по себе не ставит job в `succeeded`: конец init, индекс и resolve подключаются вместе с шагом `chunks`. Пока статус остается `running` или `waiting_llm`, heartbeat продолжается.

`scripts/check-contracts.sh` сверяет промпты и JSON Schema шагов с тегом из `spec.lock`. Форма команды, повтора и DLQ сверена с AsyncAPI и `docs/contracts/events.md` того же комплекта `spec-v1.1`.

Лог пишется в stdout библиотекой `structlog`. Каждая строка это JSON с полями `ts` (UTC, RFC3339Nano), `level` (`debug`, `info`, `warn`, `error`), `service` (`daas-analyzer`) и `msg`.

## Разбор tree-sitter

`daas_analyzer.parsers.treesitter` читает файл или каталог и отдаёт символы шести языков из ADR-0008. Каталог `.git` не читается. Контракты OpenAPI, proto и AsyncAPI этим модулем не разбираются: у них другое расширение, поэтому они попадают в `unparsed`.

| Расширение | Язык | Что извлекается |
| --- | --- | --- |
| `.go` | Go | функции, методы, `http.Handle` и `http.HandleFunc`, вызовы `GET`/`POST`/`PUT`/`PATCH`/`DELETE` у gin и echo, `grpc.NewServer`, `grpc.Dial`, `Register*Server` |
| `.java` | Java | классы, методы, аннотации Spring `*Mapping` |
| `.kt`, `.kts` | Kotlin | функции и методы, те же аннотации маршрутов |
| `.py` | Python | функции, методы, классы, декораторы Flask и FastAPI |
| `.ts`, `.mts`, `.cts` | TypeScript | функции, методы, классы, экспорты, вызовы `fetch` и `axios`, с типами в подписи |
| `.tsx` | TSX | то же, поле `language` равно `tsx` |
| `.js`, `.jsx`, `.mjs`, `.cjs` | JavaScript | то же, что TypeScript, без типов: подпись берётся из исходника как есть |

У символа есть `path`, `start_line`, `end_line` (с 1), `symbol`, `kind`, `signature`, `structure` и `language`. `kind` это `function`, `method`, `class`, `route`, `call` или `export`. `structure` называет каркас: `http`, `gin`, `echo`, `grpc`, `spring`, `flask`, `fastapi`, `fetch`, `axios`, либо `function`, `method`, `class`, `export`. Если в файле импортированы и gin, и echo, глагол маршрута получает `structure=route`. Декоратор `get`/`post` при обоих импортах Flask и FastAPI тоже получает `route`. Декоратор `route` всегда `flask`, `api_route` всегда `fastapi`.

Файл другого расширения не парсится. Его текст, не длиннее 400 строк, лежит в `unparsed` с причиной `unsupported`. Нулевой байт или байты не в UTF-8 дают причину `binary` и пустой текст, даже если расширение поддерживается. Симлинк на отсутствующий файл даёт `unreadable`. Если из-за синтаксической ошибки не извлечён ни один символ, причина `syntax`, текст тоже обрезан до 400 строк. Целая функция перед таким хвостом остаётся символом, и тогда файл целиком в `unparsed` не копируется.

Один вызов пишет одну JSON-строку `Исходники разобраны` с `event_type=source_extract`, `symbol_count` и `unparsed_count`. Текст файла, подпись и секрет в эту строку не попадают.

```python
from pathlib import Path

from daas_analyzer.parsers.treesitter import extract_source

report = extract_source(Path("/tmp/daas/job/src"))
facts = report.facts()
unparsed = report.unparsed_inputs()
```

Эти факты читает шаг `api`. AC-ANALYZER-003 закрывает этот шаг: у Go-маршрута в `api_operation.code_path` лежит путь из tree-sitter, а `example.rs` входит во вход LLM как `unparsed_files`.

## Детерминированные эмбеддинги

`daas_analyzer.llm.embed` считает dense и sparse в процессе и в сеть не ходит. Алгоритм тот же, что в `docs/data/qdrant.md` тега `spec-v1.1` (текст совпадает с `spec-v1.0`) и в llm-mock / llm-bridge режима `deterministic`.

Вызов:

```python
from daas_analyzer.llm.embed import deterministic_embedding

vectors = deterministic_embedding("checkout")
dense = vectors.dense  # 1024 числа после L2-нормы, источник det_v1
sparse = vectors.sparse  # indices и values
```

Dense. `SHA-256` сырых байт UTF-8, без обрезки, без смены регистра и без `trim`. Дальше блоки `SHA-256(digest || uint32be(counter))`, пока не наберётся 4096 байт. Каждые 4 байта становятся числом `(uint32 / 2^32) * 2 - 1`, затем L2-норма. Если норма равна 0, первая компонента `1.0`, остальные `0`. Размерность 1024, как `DAAS_EMBEDDING_DIM`. Для `DAAS_LLM_PROVIDER=mock` и для bridge-режима `deterministic` источник `det_v1`, коллекция `docs_det_v1_1024`.

Sparse. Токен: последовательность латиницы, цифр, `_` и кириллицы `U+0400-U+04FF`, приведённая к нижнему регистру. Короче 2 символов токен отбрасывается. Индекс равен первым 4 байтам `SHA-256` токена по модулю `1000003`. Вес равен `1 + ln(1 + число вхождений)`. Совпавшие индексы суммируются и отдаются по возрастанию. Вес зависит только от числа вхождений в этом тексте. Модель `Qdrant/bm25` не используется.

На уровне `debug` одна JSON-строка: `embedding_source`, `dense_dim`, `sparse_count`, `text_chars`. Текст чанка и числа вектора в лог не пишутся. На уровне `info` расчёт молчит.

Эталон фразы `checkout` для AC-ANALYZER-016 лежит в `testdata/det_v1_checkout.json`.

## Клиент LLM

`daas_analyzer.llm.client.LlmClient` вызывает OpenAI-совместимые `POST /v1/chat/completions` и `POST /v1/embeddings`. Адрес и модели читаются только из окружения.

| Имя | Роль |
| --- | --- |
| `DAAS_LLM_BASE_URL` | база real-провайдера, без завершающего слэша |
| `DAAS_LLM_API_KEY` | ключ, обязателен при `real` |
| `DAAS_LLM_MODEL_ANALYSIS` | роль ANALYSIS, дефолт `anthropic/claude-sonnet-5` |
| `DAAS_LLM_MODEL_FAST` | роль FAST, дефолт `openai/gpt-5.4-nano` |
| `DAAS_LLM_MODEL_EMBEDDING` | роль EMBEDDING, дефолт `timeweb/bge-m3` |
| `DAAS_LLM_MODEL_FALLBACK` | роль FALLBACK, дефолт `deepseek/deepseek-v4-pro` |
| `DAAS_LLM_TIMEOUT_*_SEC` | таймаут одного HTTP-вызова роли в режиме real |
| `DAAS_LLM_BRIDGE_TIMEOUT_SEC` | общий таймаут в режиме bridge, дефолт 900 |
| `DAAS_LLM_MAX_RETRIES` | повторы, дефолт 3 |
| `DAAS_LLM_RETRY_BASE_SEC` / `DAAS_LLM_RETRY_CAP_SEC` | пауза `min(cap, base * 2^(n-1))`, дефолт 1 и 30 |
| `DAAS_LLM_MAX_CONCURRENCY` | одновременные вызовы, дефолт 2 |
| `DAAS_LLM_RPM` | старты в минуту для `real` |
| `DAAS_BRIDGE_EMBEDDING_MODE` | `deterministic` или `remote`, дефолт `deterministic` |

При `mock` база клиента `http://llm-mock:8090/v1`, при `bridge` `http://llm-bridge:8091/v1`. Таймаут mock фиксирован: 5 с. В bridge таймаут всех ролей равен `DAAS_LLM_BRIDGE_TIMEOUT_SEC`.

Ключ перед заголовком нормализуется ещё раз: обрезаются края, снимается одна пара кавычек и один префикс `Bearer `. В запрос уходит `Authorization: Bearer {ключ}`. Пустой результат заголовок не ставит. Значение ключа в лог, текст ошибки и repr настроек не попадает.

Chat передаёт `response_format` с `type=json_schema` и именем схемы в `json_schema.name`. Заголовок `X-Daas-Model-Role` есть у каждого вызова. `X-Daas-Fixture-Key` добавляется в режиме mock.

Транспорт роли: 1 исходный вызов и ещё до `DAAS_LLM_MAX_RETRIES` повторов, всего 4 при дефолте. Повтор на 408, 429, 500, 502, 503, 504, на обрыве соединения и на таймауте. К паузе добавляется джиттер от 0 до 250 мс. После бюджета ANALYSIS или FAST клиент один раз вызывает FALLBACK с тем же бюджетом. FAST не переходит на ANALYSIS. 401 и 403 дают `LLM_AUTH` сразу: без повтора и без FALLBACK.

Контур схемы делит тот же счётчик вызовов роли. Ответ не JSON или не по JSON Schema повторяется, а в конец user-сообщения дописывается текст ошибки. Если FALLBACK тоже не прошёл схему, код `LLM_SCHEMA`. Если транспорт исчерпан у обеих ролей, код `LLM_TRANSPORT`.

Одновременно идёт не больше `DAAS_LLM_MAX_CONCURRENCY` HTTP-вызовов. В режиме `real` стартов не больше `DAAS_LLM_RPM` в минуту. Лишние ждут внутри процесса. Наружу это не ответ 429.

Если провайдер не прислал `usage`, токены равны `ceil(число символов промпта и ответа / 4)`, а в output шага пишется `usage_estimated=true`. Сумма выше потолка шага даёт `STEP_TOKEN_CEILING`, предыдущий успешный шаг остаётся. Если токены job уже достигли `DAAS_INIT_TOKEN_BUDGET`, следующий вызов не стартует и код `TOKEN_BUDGET_EXCEEDED`.

Эмбеддинги при `mock` и при `bridge` + `deterministic` считаются локально, HTTP нет. В остальных режимах клиент делает `DAAS_LLM_MAX_RETRIES` попыток и затем `EMBEDDING_FAILED`. Вектор не длины 1024 даёт `EMBEDDING_DIM_MISMATCH`, точка не пишется.

Каждый HTTP-вызов пишет JSON-строку с `event_type`, `metric=llm_calls`, ролью, моделью, именем схемы, номером попытки, HTTP-статусом и `latency_ms`. Текст промпта и числа вектора в строку не входят.

## Чекпоинты шагов

`resume_init_steps` проводит шаги init в фиксированном порядке: `project_map`, `modules`, `api`, `integrations`, `documentation`, `chunks`. Следующий шаг не начинается, пока предыдущий не `succeeded`. Потребитель `q.init` этот сценарий шагов сам не прогоняет: он подтверждает сообщение, готовит git и вооружает ожидание bridge. Сценарий шага по-прежнему закрывают use case и репозиторий `job_step`.

Перед вызовом модели считается `input_hash`. Это SHA-256 канонического JSON в UTF-8: ключи отсортированы, разделители без пробелов. В объект входят `commit_sha`, `schema_name` и `messages` (роль и текст, порядок сообщений сохраняется). Смена sha коммита или имени схемы меняет хеш, поэтому чекпоинт реанализа больше не подходит.

Если строка `job_step` для этого шага уже `succeeded` и `input_hash` совпал, модель не вызывается. Журнал вызовов шага не получает новую запись клиента LLM, наружу возвращается сохранённый `output`. Счётчик токенов job повторно не растёт. Строка в базе не переписывается.

Если хеш другой или статус не `succeeded` (строки нет, `pending`, `running`, `failed`, `skipped`), шаг выполняется заново и чекпоинт обновляется. Перед вызовом статус строки `running`, после ответа `succeeded` или `failed`. Обрыв после успешного `modules` при повторном сообщении не вызывает LLM для `project_map` и `modules`, а незавершённый `api` начинается заново. Это AC-ANALYZER-001 и AC-ANALYZER-002.

Пропуск пишет одну JSON-строку `Шаг пропущен, чекпоинт совпал` с полями `event_type=step_checkpoint`, `step`, `job_id` и `schema`. Текст промпта, тело ответа и секреты в строку не входят.

Таблица совпадает с `job_step` в `docs/data/postgres-ddl.sql` тега `spec-v1.1`. Уникальность `(job_id, step_code)`. Колонки: `input_hash`, `output`, `status`, `error_code`, `error_message`, `token_usage`, `started_at`, `finished_at`. Пишет `JobStepRepository`. Новых переменных окружения нет.

```python
# job_id, service_id, client, dsn, head_sha и modules_schema задаёт вызывающий код.
from daas_analyzer.db.repo import JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage
from daas_analyzer.pipelines.init import StepPlan, resume_init_steps

job = JobCheckpoint(job_id=job_id, service_id=service_id, status="running")
plan = StepPlan(
    step_code="modules",
    schema_name="modules",
    role="analysis",
    messages=(ChatMessage("user", "модули"),),
    schema=modules_schema,
    commit_sha=head_sha,
)
resume_init_steps(job, client, [plan], JobStepRepository(dsn))
```

## Шаг project_map

`execute_project_map` выполняет шаг `project_map`. Роль модели `ANALYSIS`, имя схемы `project_map`, потолок `DAAS_STEP_TOKEN_CEILING_PROJECT_MAP` (дефолт 80000). Файл `src/daas_analyzer/pipelines/steps/project_map.schema.json` побайтно совпадает с `docs/contracts/llm/project_map.schema.json` тега из `spec.lock`. Ответ проверяется этой схемой (Draft 2020-12) внутри клиента. Невалидный ответ даёт `LLM_SCHEMA`: описание и стек не меняются, строка `job_step` остаётся `failed`.

Вход user это один JSON. В нём имя схемы, потолок токенов и объект `input` с полями `repo_url`, `repo_path`, `target_branch`, `commit_sha`, `tree` и `readmes`. Дерево содержит не больше 400 путей относительно `repo_path`. README в корне этого каталога обрезается до 200 строк. Каталог `.git` и символическая ссылка, которая выходит за клон, в дерево не попадают. Первое сообщение `system` это текст из блока `text` файла `prompts/system.md`, без markdown вокруг.

После статуса `succeeded` шаг пишет паспорт сервиса:

- пустое `service.description` (пустая строка или только пробельные символы) заменяется на `description_ru`;
- уже заполненное описание не меняется, в том числе если его задал пользователь вручную;
- таблица `service_stack` переписывается целиком. Отдельного удаления только auto-строк нет: стек всегда принадлежит анализу. Повторяющееся имя сохраняет первую версию.

Чекпоинт `job_step` тот же, что в T-AN-006. Если шаг уже `succeeded` и `input_hash` совпал, модель не вызывается. Сохранённый output всё равно применяется: пустое описание заполняется, стек приводится к ответу, ручное описание остаётся. Другой sha коммита меняет хеш, и модель вызывается снова.

Успешная запись пишет одну JSON-строку `Карта проекта записана` с полями `event_type=project_map_saved`, `step`, `job_id`, `service_id`, `schema`, `description_updated` и `stack_count`. Текст промпта, текст описания, ключ и DSN в лог не попадают. Если сохранённый output не проходит схему, паспорт не меняется и пишется `project_map_rejected`.

```python
from daas_analyzer.db.repo import JobStepRepository, ProjectMapRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.project_map import (
    collect_project_map_input,
    execute_project_map,
)

source = collect_project_map_input(
    checkout,
    repo_url=repo_url,
    repo_path=repo_path,
    target_branch=target_branch,
    commit_sha=commit_sha,
)
execute_project_map(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    JobStepRepository(dsn),
    ProjectMapRepository(dsn),
    source,
)
```

AC-ANALYZER-037 проверяют `tests/test_project_map.py` и `tests/test_project_map_db.py`.

## Шаг modules

`execute_modules` выполняет шаг `modules`. Роль модели `ANALYSIS`, имя схемы `modules`, потолок `DAAS_STEP_TOKEN_CEILING_MODULES` (дефолт 120000). Файл `src/daas_analyzer/pipelines/steps/modules.schema.json` побайтно совпадает с `docs/contracts/llm/modules.schema.json` тега из `spec.lock`. Ответ проверяется этой схемой (Draft 2020-12) внутри клиента. Невалидный ответ даёт `LLM_SCHEMA`: чекпоинт `job_step` остаётся `failed`, каталог не считается принятым. Повторы транспорта и один переход на FALLBACK те же, что у клиента LLM. 401 и 403 дают `LLM_AUTH` без FALLBACK.

Вход user это один JSON. В нём имя схемы, потолок токенов и объект `input` с полями `commit_sha`, `repo_path`, `project_map` и `directories`. `project_map` это ответ предыдущего шага. `directories` это каталоги первого и второго уровня внутри `repo_path`, пути относительно этого каталога. Файлы, каталог `.git` и символические ссылки в список не входят. Ссылка, которая выводит `repo_path` за клон, отклоняется до вызова модели. Правила шага лежат в `prompts/modules.md`: один модуль на каталог, `summary_ru` по-русски, `depends_on` только имена модулей этого же ответа. Первое сообщение `system` это текст из блока `text` файла `prompts/system.md`, без markdown вокруг.

Отдельной таблицы модулей нет. JSON каталога пишется в `output` строки `job_step` со `step_code=modules`. Паспорт сервиса этот шаг не меняет.

Чекпоинт тот же, что в T-AN-006. Если шаг уже `succeeded` и `input_hash` совпал, модель не вызывается. Сохранённый JSON остаётся каталогом. Другой sha коммита, другая карта проекта или другой список каталогов меняет хеш, и модель вызывается снова. Исчерпанный транспорт ставит job в `queued` и растит attempt. `LLM_SCHEMA`, `LLM_AUTH`, `STEP_TOKEN_CEILING` и `TOKEN_BUDGET_EXCEEDED` attempt не растят.

Успешный каталог пишет одну JSON-строку `Каталог модулей записан` с полями `event_type=modules_saved`, `step`, `job_id`, `service_id`, `schema` и `module_count`. Текст промпта, `summary_ru`, ключ и DSN в лог не попадают. Если сохранённый output не проходит схему, строка не переписывается и пишется `modules_rejected`.

```python
from daas_analyzer.db.repo import JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.modules import (
    collect_modules_input,
    execute_modules,
)

source = collect_modules_input(
    checkout,
    repo_path=repo_path,
    commit_sha=commit_sha,
    project_map=project_map_content,
)
execute_modules(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    JobStepRepository(dsn),
    source,
)
```

AC-ANALYZER-038 проверяют `tests/test_modules.py` и `tests/test_modules_db.py`.

## Шаг api

`execute_api` выполняет шаг `api`. Роль модели `ANALYSIS`, имя схемы `api`, потолок `DAAS_STEP_TOKEN_CEILING_API` (дефолт 150000). Файл `src/daas_analyzer/pipelines/steps/api.schema.json` побайтно совпадает с `docs/contracts/llm/api.schema.json` тега из `spec.lock`. Ответ проверяется этой схемой (Draft 2020-12) внутри клиента. Невалидный ответ даёт `LLM_SCHEMA`: строки `api_operation` и `api_contract` не меняются, `job_step` остаётся `failed`. 401 и 403 дают `LLM_AUTH` без повтора и без FALLBACK. Исчерпанный транспорт даёт `LLM_TRANSPORT`. Потолок шага даёт `STEP_TOKEN_CEILING`, бюджет job даёт `TOKEN_BUDGET_EXCEEDED`. Эти постоянные коды не растят attempt.

Вход user это один JSON. В нём имя схемы, потолок токенов и объект `input`. В `input` есть `commit_sha`, `repo_path`, `facts`, `contracts`, `unparsed_files` и `parse_errors`. Факт tree-sitter содержит только `path`, `start_line`, `end_line`, `symbol` и `kind`. Контракт во входе содержит `kind`, `name` и список операций, без тела файла. `unparsed_files` берётся у tree-sitter, текст уже обрезан до 400 строк, файлы контрактов туда не дублируются. Ошибка разбора OpenAPI, proto или AsyncAPI попадает в `parse_errors` и шаг не останавливает. Каталог `.git` не читается. Ссылка, которая выводит `repo_path` за клон, отклоняется до вызова модели. Первое сообщение `system` это текст из блока `text` файла `prompts/system.md`.

После статуса `succeeded` шаг одной транзакцией заменяет контракты и операции сервиса:

- `api_contract` получает JSON разобранного файла и `commit_sha`. Повтор с тем же набором не оставляет вторую строку: уникальность `(service_id, kind, name)`;
- `api_operation` получает только операцию, у которой есть факт парсера или операция контракта. `kind=http` хранится как `openapi` (method - глагол, `path_or_name` - путь), `grpc` как `proto` (method - `package.Service/Method`), `broker` как `asyncapi` (method - `publish` или `consume`). `summary` это одна русская фраза. `code_path`, `code_start` и `code_end` копируются из совпавшего факта tree-sitter. Если факта нет, эти поля пустые;
- операция без факта и без контракта, с двумя фразами или с неверным method в таблицу не попадает;
- список `contracts` из ответа модели в таблицу не копируется. Пишутся файлы, которые разобрал парсер.

Чекпоинт `job_step` со `step_code=api` тот же, что у `project_map` и `modules`. Если шаг уже `succeeded` и `input_hash` совпал, модель не вызывается, строка чекпоинта не переписывается, а таблицы приводятся к сохранённому ответу и текущему разбору. Другой sha коммита меняет хеш. Таблицы меняются только после `succeeded`.

Успешная запись пишет одну JSON-строку `Операции API записаны` с полями `event_type=api_saved`, `step`, `job_id`, `service_id`, `schema`, `operation_count` и `contract_count`. Текст промпта, тело контракта, `summary` и секреты в лог не попадают. Если сохранённый output не проходит схему, таблицы не меняются и пишется `api_rejected`.

```python
from daas_analyzer.db.repo import ApiRepository, JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.api import collect_api_input, execute_api

source = collect_api_input(checkout, repo_path=repo_path, commit_sha=commit_sha)
execute_api(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    JobStepRepository(dsn),
    ApiRepository(dsn),
    source,
)
```

AC-ANALYZER-003 проверяют `tests/test_api.py` и `tests/test_api_db.py`.

## Шаг integrations

`run_integrations` вызывает роль ANALYSIS со схемой `integrations` (Draft 2020-12, потолок 150000). Файл схемы лежит рядом с шагом и побайтно совпадает с `docs/contracts/llm/integrations.schema.json` тега из `spec.lock`. Примеры `testdata/integrations.json` и `testdata/inventory_integrations.json` проходят эту схему.

Перед вызовом из текста входа удаляются значения после `=`, строки подключения (остаются движок и имя базы) и заголовок Authorization. В `service_key_env` пишутся только имя и описание, `source=auto`. Если имя содержит префикс или суффикс `PASSWORD`, `SECRET`, `TOKEN` или `KEY`, либо значение было строкой подключения, описание фиксированное: `секрет, значение не сохраняется`. Уже существующее имя, в том числе manual, не перезаписывается.

Отпечаток HTTP хранится как `host:port` без схемы. gRPC оставляет `package.Service` и не записывает это имя в `target_alias`. У брокера `producer` становится `direction=out`, `consumer` становится `direction=in`, `broker_protocol` обязателен. У остальных kind `direction=out`. `confidence` копируется из `confidence_hint`.

Успешный ответ одной транзакцией пишет `integration`, `fingerprint`, `service_database`, `service_broker_resource`, `service_key_env` и узлы графа. Узел `kind=service` создаётся для сервиса, если его ещё нет. На каждую базу создаётся узел `kind=database` с подписью `{name} db`, `owner_service_id` сервиса и `tenant_id` тенанта. Лишний узел базы этого сервиса удаляется, а у связей на него `target_node_id` становится пустым. У связи `kind=db` `target_node_id` указывает на узел этой базы, `target_service_id` пустой.

Повтор с тем же `input_hash` и `step_code=integrations` модель не вызывает и строки не дублирует. Другой sha коммита пишет снимок заново: пропавшая база удаляет свой узел, прежняя связь этой базы остаётся с пустым `target_node_id` и `active=false`.

Ошибки шага те же, что у клиента LLM. `LLM_AUTH` и `LLM_SCHEMA` сразу `failed`, attempt не растёт. `LLM_TRANSPORT` при attempt меньше 5 возвращает job в `queued`. `STEP_TOKEN_CEILING` и `TOKEN_BUDGET_EXCEEDED` не пишут паспорт и оставляют предыдущий успешный шаг.

`run_update` при triage `structural` вызывает этот шаг и затем minimal-edit только перечисленных разделов. Пустой список разделов даёт `LLM_SCHEMA`, модель не вызывается. `cosmetic` шаг integrations не вызывает. Текст чужого раздела в minimal-edit не попадает.

## Шаг triage

`run_triage` классифицирует diff обновления. Роль модели `FAST`, имя схемы `triage`, таймаут `DAAS_LLM_TIMEOUT_FAST_SEC` (дефолт 45 с). Имя модели берётся из `DAAS_LLM_MODEL_FAST`. Если ответ не проходит схему, клиент повторяет вызов и один раз переходит на `DAAS_LLM_MODEL_FALLBACK`. Классы `local` и `structural` передают `affected_sections` дальше: minimal-edit идёт ролью `ANALYSIS` и моделью `DAAS_LLM_MODEL_ANALYSIS`. `structural` перед этим повторяет шаг `integrations`.

Файл `src/daas_analyzer/pipelines/steps/triage.schema.json` побайтно совпадает с `docs/contracts/llm/triage.schema.json` тега из `spec.lock`. Пример `testdata/triage.json` проходит эту схему (Draft 2020-12).

Вход user: правила из `prompts/triage.md`, имя схемы, потолок 8000 и JSON со списком файлов и slug разделов. У файла есть `path`, `status` и `diff`. Список вместе с diff обрезается до 512 КиБ. Текст разделов в этот вызов не входит. Значения после `=` у имён с `PASSWORD`, `SECRET`, `TOKEN` или `KEY`, строки подключения и заголовок Authorization из diff убираются до вызова. Отдельного потолка в env нет. Если оценка входа, `ceil(символы / 4)`, больше 8000, класс принудительно `full_reanalysis` и модель не вызывается.

| class | Действие |
| --- | --- |
| `cosmetic` | текст разделов не меняется, `last_documented_sha` становится head, строка outbox с `routing_key=job.index` не пишется |
| `local` | minimal-edit только перечисленных slug |
| `structural` | шаг integrations и minimal-edit перечисленных slug |
| `full_reanalysis` | разделы и sha не меняются, список затронутых разделов пуст |

Пустой `affected_sections` при `local` или `structural` даёт `LLM_SCHEMA`: attempt не растёт, sha остаётся прежним, minimal-edit не вызывается. Невалидный JSON после повторов FAST и FALLBACK тоже даёт `LLM_SCHEMA`. Сбой записи sha не меняет разделы. Текст исключения и строка подключения в лог не попадают.

Успех пишет одну JSON-строку `Изменения классифицированы` с полями `event_type=triage_classified`, `step`, `job_id`, `service_id`, `schema`, `triage_class`, `section_count`, `diff_bytes`, `file_count`, `tokens`, `token_estimate` и `forced`. Diff, промпт, `reason_ru` и секреты в лог не попадают. Для `cosmetic` следом идёт `triage_sha_advanced` с `documented_sha`. Отказ пишет `triage_rejected` и `error_code`.

```python
from daas_analyzer.db.repo import DocumentationRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest
from daas_analyzer.pipelines.steps.triage import ChangedFile, run_triage

run_triage(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    [ChangedFile(path="internal/order.go", status="modified", diff="// комментарий\n")],
    sections={"overview": "Обзор сервиса."},
    request=IntegrationRequest(
        tenant_id=tenant_id,
        service_id=service_id,
        service_name="checkout",
        commit_sha=head_sha,
    ),
    head=DocumentationRepository(dsn),
)
```

AC-ANALYZER-009 проверяют `tests/test_triage.py` и `tests/test_triage_db.py`.

`save_documentation_section` пишет `body_md` как есть. Блок mermaid с синтаксической ошибкой сохраняется, job из-за mermaid не падает.

## Шаг documentation

`execute_documentation` выполняет шаг `documentation`. Роль модели `ANALYSIS`, имя схемы `documentation`, потолок `DAAS_STEP_TOKEN_CEILING_DOCUMENTATION` (дефолт 350000). Файл `src/daas_analyzer/pipelines/steps/documentation.schema.json` побайтно совпадает с `docs/contracts/llm/documentation.schema.json` тега из `spec.lock`. Пример `testdata/documentation.json` проходит эту схему (Draft 2020-12). Невалидный ответ даёт `LLM_SCHEMA`: разделы не пишутся, `job_step` остаётся `failed`. 401 и 403 дают `LLM_AUTH` без FALLBACK. Исчерпанный транспорт даёт `LLM_TRANSPORT`. Потолок шага даёт `STEP_TOKEN_CEILING`. Эти постоянные коды не растят attempt.

Вход user это один JSON. В нём имя схемы, потолок токенов и объект `input` с полями `commit_sha`, `repo_path`, `project_map`, `modules`, `operations`, `integrations` и `readme`. Это не весь репозиторий: в промпт попадает текст README в корне `repo_path`. Значения в строках подключения и заголовке Authorization из входа убираются до вызова модели. Первое сообщение `system` это текст из блока `text` файла `prompts/system.md` и текст скилла `skills/russian-docs.md`.

После статуса `succeeded` шаг проверяет ответ и одной транзакцией пишет разделы:

- в наборе есть `overview`, разделов не больше 12, slug не повторяется;
- `body_md` не длиннее 20000 символов. Доля кириллицы считается по буквам Unicode вне блоков между тройными обратными кавычками. Если таких букв меньше 20, проверка пропускается. Иначе доля не меньше 0.5, иначе `RUSSIAN_RATIO` и раздел не записывается;
- у каждого раздела есть `source_ref`. Путь относителен `repo_path`, файл есть в клоне, `end_line` не больше числа строк файла и не меньше `start_line`. Файла нет: `SOURCE_REF_MISSING`, транзакция не коммитится. Чужой путь с `..` тоже не принимается;
- `doc_section` обновляется по `(service_id, slug)`, пишется `doc_section_version` с `source=init` и заменяются `source_ref`. Повтор того же текста не добавляет вторую версию. `body_md` сохраняется как пришёл, в том числе блок mermaid с ошибкой синтаксиса;
- полный реанализ вызывает тот же шаг с `source=reanalyze`. Раздела, которого нет в новом ответе, больше нет: строка `doc_section` удаляется вместе с чанками. Обычный init чужой slug не удаляет.

Чекпоинт `job_step` со `step_code=documentation` тот же, что у предыдущих шагов. Если шаг уже `succeeded` и `input_hash` совпал, модель не вызывается. Другой sha коммита или другой README меняет хеш. Если сумма токенов job уже достигла `DAAS_INIT_TOKEN_BUDGET` (дефолт 1000000), следующий вызов не стартует, код `TOKEN_BUDGET_EXCEEDED`, последний успешный `job_step` остаётся.

`run_update` при переданном каталоге клона проверяет ответ minimal-edit теми же правилами длины, строк и файла. `end_line` больше числа строк или `body_md` длиннее 20000 не коммитится. Длина 20000 при верных строках коммитится, `source=update`, соседний раздел не меняется. Без каталога клона minimal-edit по-прежнему только вызывает модель.

Успешная запись пишет одну JSON-строку `Документация записана` с полями `event_type=documentation_saved`, `step`, `job_id`, `service_id`, `schema`, `section_count` и `source`. Текст раздела, промпт и секреты в лог не попадают. Отказ пишет `documentation_rejected` и код ошибки.

```python
from daas_analyzer.db.repo import DocumentationRepository, JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.documentation import (
    collect_documentation_input,
    execute_documentation,
)

source = collect_documentation_input(
    checkout,
    repo_path=repo_path,
    commit_sha=commit_sha,
    project_map=project_map,
    modules=modules,
    operations=operations,
    integrations=integrations,
)
execute_documentation(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    JobStepRepository(dsn),
    DocumentationRepository(dsn),
    source,
)
```

AC-ANALYZER-004, AC-ANALYZER-005, AC-ANALYZER-006, AC-ANALYZER-029 и AC-ANALYZER-035 проверяют `tests/test_documentation.py` и `tests/test_documentation_db.py`.

## Шаг chunks

`execute_chunks` выполняет шаг `chunks`. Роль модели `ANALYSIS`, имя схемы `chunks`, потолок `DAAS_STEP_TOKEN_CEILING_CHUNKS` (дефолт 100000). Файл `src/daas_analyzer/pipelines/steps/chunks.schema.json` побайтно совпадает с `docs/contracts/llm/chunks.schema.json` тега из `spec.lock`. Пример `testdata/chunks.json` проходит эту схему. Ответ проверяется схемой Draft 2020-12 внутри клиента. Невалидный JSON даёт `LLM_SCHEMA`.

Вход user это один JSON. В нём имя схемы, потолок и объект `input` с `commit_sha`, `repo_path`, списком разделов (`slug` и `body_chars`) и списком функций (`path`, `start_line`, `end_line`). Текст раздела и тело файла модели не отправляются. Первое сообщение `system` это текст из `prompts/system.md` и скилл `skills/chunking.md`.

Дальше воркер сам вырезает текст:

- непустой план обязан лежать внутри раздела и файла. `end_char` больше `start_char`, кусок документа не длиннее `DAAS_DOC_CHUNK_MAX_CHARS` (дефолт 1500), кусок кода не длиннее `DAAS_CODE_CHUNK_MAX_LINES` (дефолт 200) и не длиннее 4000 символов. Иначе шаг `failed` с `LLM_SCHEMA`, `doc_chunk` не меняется, attempt не растёт;
- оба массива пустые: воркер строит план сам. Раздел режется по заголовкам Markdown вне блоков кода, затем по абзацам и пробелам, не посреди слова, пока кусок не длиннее предела. Код режется по функциям и методам tree-sitter. Функция длиннее 200 строк или 4000 символов продолжается следующим окном. Вложенная функция внутри уже взятого диапазона отдельно не пишется;
- `doc_chunk.id` и id точки Qdrant это UUIDv5. Namespace `11111111-2222-3333-4444-555555555555`, имя `{kind}:{service_id}:{stable_key}`. У документа `stable_key` это `{section_id}:{ordinal}`, у кода `{path}:{start_line}:{end_line}`. `content_hash` это SHA-256 UTF-8 текста и в id не входит. Тот же ключ при другом тексте остаётся тем же UUID.

Запись одна транзакция: строки `doc_chunk` с `embedding_source` `det_v1` или `bge_m3` (mock и bridge deterministic дают `det_v1`, real и bridge remote дают `bge_m3`), `active=false` у пропавших чанков сервиса, job `kind=index` и брокерная строка `job.index`. Если upsert и delete пустые, job индексации не создаётся. Пока предыдущий job `index` ещё `queued` или `running`, новая пачка не фиксируется: код `UNHANDLED`, текст чанков остаётся прежним.

Чекпоинт `job_step` со `step_code=chunks` тот же, что у предыдущих шагов. Совпавший `input_hash` не вызывает модель и заново применяет сохранённый план к текущему тексту.

Успех пишет одну JSON-строку `Чанки записаны` с `event_type=chunks_saved`, `step`, `job_id`, `service_id`, `schema`, `chunk_count`, `doc_count`, `code_count`, `upsert_count`, `delete_count`. Текст чанка, промпт и секреты в лог не попадают. Отказ пишет `chunks_rejected`.

```python
from daas_analyzer.db.repo import ChunkRepository, JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.pipelines.steps.chunks import ChunkSection, collect_chunks_input, execute_chunks

source = collect_chunks_input(
    checkout,
    repo_path=repo_path,
    commit_sha=commit_sha,
    sections=(ChunkSection(section_id, "overview", "Обзор", body_md),),
)
execute_chunks(
    JobCheckpoint(job_id=job_id, service_id=service_id, status="running"),
    client,
    JobStepRepository(dsn),
    ChunkRepository(dsn),
    source,
    trace_id=trace_id,
)
```

AC-ANALYZER-013 проверяют `tests/test_chunks.py` и `tests/test_chunks_db.py`.

## Запись Qdrant

`execute_index` обрабатывает `IndexJob`. Клиент `QdrantHttp` ходит в `DAAS_QDRANT_URL`. Непустой `DAAS_QDRANT_API_KEY` уходит заголовком `api-key` и в лог не пишется. Алиас берётся из `DAAS_QDRANT_ALIAS` (дефолт `docs_active`). Dense считает `LlmClient.embed`, sparse всегда локальный. В payload точки есть организация, тенант, сервис, вид, раздел, путь, строки, sha, `content_hash`, источник, имя сервиса, алиасы, язык и текст.

Частичная пачка (`full_rebuild=false`):

- если алиаса нет, создаётся коллекция `docs_det_v1_1024` или `docs_bge_m3_1024`, keyword-индексы payload и алиас. Это не ошибка;
- если коллекция за алиасом другого источника, точки не пишутся, код `EMBEDDING_SOURCE_MISMATCH`;
- у точки с тем же `content_hash` эмбеддинг не считается. Иначе upsert. `deletes` удаляет только перечисленные id;
- успех ставит job `index` в `succeeded`, пишет SSE `index.completed` и ключ `consumer_inbox` (`consumer=indexer`, SHA-256 канонического JSON). Повтор того же сообщения Qdrant не трогает.

Полная переиндексация (`full_rebuild=true`) пишет в новую коллекцию `docs_{source}_1024_build_{YYYYMMDDHHMMSS}`, не в алиас. Перед записью запоминается физическое имя за алиасом. На сверке:

- если алиас смотрит уже в другую коллекцию, job `failed`, код `INDEX_ALIAS_MOVED`, новая коллекция удаляется, если алиас на неё не переключился;
- если число точек не равно числу активных `doc_chunk` этого источника, алиас не переключается, новая коллекция удаляется, код `INDEX_COUNT_MISMATCH`;
- если сверка сошлась, алиас переключается одной операцией, прежняя коллекция удаляется.

Оба кода постоянные: attempt не растёт. Недоступный Qdrant даёт `UNHANDLED` без тела ответа и без ключа.

```python
from daas_analyzer.db.repo import ChunkRepository
from daas_analyzer.indexing.qdrant import QdrantHttp, execute_index

execute_index(
    message,
    client,
    ChunkRepository(dsn),
    QdrantHttp(settings.qdrant_url, settings.qdrant_api_key),
    alias=settings.qdrant_alias,
)
```

AC-ANALYZER-032 проверяют `tests/test_qdrant.py` и `tests/test_chunks_db.py`.

Лог успеха: `event_type=integrations_saved`, счётчики строк, `job_id`, `service_id`, `tenant_id`. Текст промпта, описания, отпечатки и значения env в лог не входят.

## Подготовка git

`prepare_git_for_init` выполняет шаг git для init. Каталог клона на успехе остаётся у вызывающего. При ошибке каталог удаляется, а `last_commit_at` не возвращается.

1. Job в статусе `cancelled` не ходит в core и git.
2. `GET http://core:8080/internal/tenants/{tenantId}/git-credential`. Путь и поле `token` (строка или null) совпадают с OpenAPI core. Ответ не `200` не начинает clone и не подставляет `DAAS_GIT_DEPLOY_TOKEN`. `404` даёт постоянный `GIT_CREDENTIAL`, attempt не растёт. `500`, таймаут и обрыв дают временный `GIT_CREDENTIAL`, attempt растёт. Тело ответа в лог и в текст ошибки не копируется.
3. Непустой `token` идёт в clone. `null` и пустая строка заменяются нормализованным `DAAS_GIT_DEPLOY_TOKEN`. Если и он пуст, clone идёт без кредов. Токен с переводом строки или NUL отклоняется постоянным `GIT_CREDENTIAL`, запасной токен при этом не берётся.
4. Токен попадает в git только через `GIT_ASKPASS`: на запрос пароля скрипт печатает токен, на запрос имени пользователя печатает `git`. В URL, argv и окружении процесса git токена нет. Из URL перед вызовом снимается userinfo. `DAAS_TOKEN_ENCRYPTION_KEY` код не читает и в окружение git не копирует. stderr git в текст ошибки не копируется.
5. `git ls-remote --symref`. Пустая ветка при `target_branch_source=default` получает имя из `HEAD`, source остаётся `default`. Нет ветки в ответе: `GIT_BRANCH_NOT_FOUND`, attempt не растёт.
6. Shallow clone глубины 1. Ненулевой код без таймаута и без отказа в кредах это постоянный `GIT_CLONE`. Stderr с `Authentication failed` и код 128 это `GIT_AUTH`, attempt не растёт. Таймаут git это временный `GIT_CLONE`.
7. Archived. Схема `file` и хост `demo.local` читают `daas-meta.json` в корне клона и не ходят в API хостинга. Дата из файла заменяет `git log`. Если ключ `archived` это boolean, `archived_known=true`. Если ключа нет, `archived=false` и `archived_known=false`. Для хоста `github.com` вызывается `GET {DAAS_GITHUB_API_URL}/repos/{owner}/{repo}` без токена. Ответ 200 с boolean `archived` ставит `archived_known=true`. Иной ответ, таймаут и обрыв init не роняют. Для `gitlab.com` при наличии токена вызывается `GET https://gitlab.com/api/v4/projects/{path}` с заголовком `PRIVATE-TOKEN`. Без токена и для любого другого хоста HTTP за archived нет.
8. Без даты в `daas-meta.json` поле `last_commit_at` берётся из `git log -1 --format=%cI`. Признак устаревания: `archived=true` при `archived_known=true` даёт `stale` и причину `archived`. Иначе коммит старше `DAAS_STALE_AFTER_DAYS` (дефолт 90) даёт `stale` и причину `no_commits`. В профиле test момент сравнения задаёт `DAAS_CLOCK_NOW`.

`clone_for_init` по-прежнему только `git clone --depth 1` для отсутствующего каталога: постоянный `GIT_CLONE`, attempt не растёт. Таймаут этого вызова тоже возвращает job в `queued`.

Таймаут ls-remote, clone и HTTP API провайдера задаётся аргументом. На процессе это `DAAS_GIT_HTTP_TIMEOUT_SEC`, дефолт 60.

## Переменные окружения

Полный список и дефолты задаёт `docs/config/env.md` репозитория `daas-infra` на теге `spec-v1.0`. Процесс читает только свои переменные.

Обязательны `DAAS_ANALYZER_DATABASE_URL` и `DAAS_RABBITMQ_URL`. Пустая строка значит «не задано».

Остальные значения берутся из дефолтов, если переменная не задана:

| Имя | Дефолт | Правило старта |
| --- | --- | --- |
| `DAAS_LLM_PROVIDER` | `mock` | только `real`, `mock` или `bridge` |
| `DAAS_LLM_BASE_URL` | `https://api.timeweb.ai/v1` | для `real`, без завершающего слэша |
| `DAAS_LLM_API_KEY` | пусто | обязателен после нормализации, если provider `real` |
| `DAAS_LLM_RPM` | `20` | для `real` больше 0, для `mock` и `bridge` ноль значит без лимита |
| `DAAS_QDRANT_URL` | `http://qdrant:6333` | HTTP Qdrant |
| `DAAS_EMBEDDING_DIM` | `1024` | другое значение останавливает старт |
| `DAAS_GITHUB_API_URL` | `https://api.github.com` | база GitHub API |
| `DAAS_GIT_DEPLOY_TOKEN` | пусто | запасной токен, если core вернул null |
| `DAAS_GIT_HTTP_TIMEOUT_SEC` | `60` | таймаут git и HTTP API провайдера |
| `DAAS_STALE_AFTER_DAYS` | `90` | порог устаревания по дате коммита |
| `DAAS_LOG_LEVEL` | `info` | `debug`, `info`, `warn` или `error` |

При `mock` базовый URL клиента становится `http://llm-mock:8090/v1`, ключ не нужен. При `bridge` URL становится `http://llm-bridge:8091/v1`, а таймаут всех ролей равен `DAAS_LLM_BRIDGE_TIMEOUT_SEC`. В остальных режимах таймаут HTTP равен таймауту роли.

`DAAS_LLM_API_KEY` и `DAAS_GIT_DEPLOY_TOKEN` нормализуются одинаково: обрезаются пробелы и переводы строк по краям, снимается одна пара кавычек, если строка целиком в них, затем снимается один префикс `Bearer `. Пустой результат значит, что ключ не задан. В логи значение не пишется.

`DAAS_PROFILE=test` разрешает `DAAS_CLOCK_NOW` в формате RFC3339. В других профилях часы игнорируются.

Пример запуска без реальных секретов, пароль в URL только плейсхолдер:

```bash
DAAS_ANALYZER_DATABASE_URL=postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable \
DAAS_RABBITMQ_URL=amqp://daas:change-me@rabbitmq:5672/ \
DAAS_LLM_PROVIDER=mock \
python -m daas_analyzer.main
```

Проверка живости: `curl -sS http://127.0.0.1:8093/healthz`.

## Локальные проверки

Нужен Python 3.12 и PostgreSQL 16. Тесты таблицы `schema_migrations` ходят в `DAAS_TEST_DATABASE_URL`. Если переменная не задана, используется `postgresql://daas:change-me@127.0.0.1:5432/daas`. Пользователю `daas` достаточно локального trust: пароль в URL тестом не проверяется и в лог не пишется.

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/pytest
bash scripts/check-contracts.sh
```

`pytest` считает покрытие пакета `daas_analyzer` и падает ниже 80 процентов строк. Каталоги `prompts` и `skills` в знаменатель не входят.

`scripts/check-contracts.sh` читает `spec.lock`, при отсутствии каталога `spec/` клонирует тег `spec-v1.0` и проверяет, что HEAD равен коммиту из lock. Каталог `src/daas_analyzer/prompts` сравнивается побайтно с `docs/analyzer/prompts`. Файлы схем `project_map`, `modules`, `api`, `integrations`, `documentation` и `chunks` сравниваются побайтно со схемами спеки. Файлы `testdata/project_map.json`, `testdata/modules.json`, `testdata/api.json`, `testdata/integrations.json`, `testdata/inventory_integrations.json`, `testdata/documentation.json` и `testdata/chunks.json` проверяются своими схемами (Draft 2020-12). Для схемы нужен пакет `jsonschema` из extra `dev`.

## Образ

Dockerfile multi-stage, базовый образ `python:3.12-slim`. Сборка ставит зависимости из `requirements.lock`, в том числе закреплённые версии tree-sitter. В runtime до смены пользователя выполняется `git config --system --add safe.directory '*'`. Поэтому clone `file:///demo/a-checkout` с чужим uid не падает с `dubious ownership`. Процесс слушает от пользователя `daas` с uid 10001. `HEALTHCHECK` запрашивает `http://127.0.0.1:8093/healthz`.

```bash
docker buildx build --platform linux/amd64,linux/arm64 --output type=cacheonly .
```

Workflow `.github/workflows/ci.yml` повторяет lint, unit с порогом 80 процентов, сверку контракта и сборку образа. В job `unit` поднимается `postgres:16`.
