# daas-analyzer

Сервис Documentation as a Service на Python 3.12. Он инициализирует и обновляет документацию репозитория, считает эмбеддинги и пишет индекс в Qdrant.

Сейчас работают каркас процесса и локальный расчёт детерминированных эмбеддингов. Воркер очередей, разбор tree-sitter, вызовы модели и запись в Qdrant подключаются следующими задачами.

## Слои

```text
mq handler -> pipeline use case -> repository / llm client / git / qdrant
```

Handler разбирает сообщение очереди и вызывает один use case. Use case не знает про SQL и JSON транспорта. Доменная модель не импортирует `asyncpg`, `httpx` и клиент Qdrant.

| Каталог | Роль |
| --- | --- |
| `src/daas_analyzer/domain` | модели и ошибки |
| `src/daas_analyzer/mq` | потребитель очередей |
| `src/daas_analyzer/pipelines` | init, update, diagnose и шаги |
| `src/daas_analyzer/db` | проверка `schema_migrations`, дальше запись документов |
| `src/daas_analyzer/llm` | клиент модели и детерминированные эмбеддинги |
| `src/daas_analyzer/git` | клон репозитория |
| `src/daas_analyzer/parsers` | tree-sitter и контракты исходников |
| `src/daas_analyzer/indexing` | запись в Qdrant |
| `src/daas_analyzer/prompts` | тексты промптов, побайтно как в спеке |
| `src/daas_analyzer/skills` | правила анализа |
| `src/daas_analyzer/config.py` | переменные окружения |
| `src/daas_analyzer/log.py` | структурный JSON-лог |

## Что делает процесс

На старте настройки читаются только из переменных окружения. Файла конфигурации нет. Если обязательная переменная отсутствует или не разбирается, процесс пишет одну JSON-строку с кодом `CONFIG_INVALID` и выходит с кодом 1. Значение ключа, токена и DSN в лог не попадает.

Дальше процесс проверяет, что в PostgreSQL есть таблица `schema_migrations`. Если таблицы нет, лог содержит `MIGRATIONS_MISSING` и код выхода не 0. Если база недоступна, лог говорит об этом без строки подключения.

После проверки процесс слушает `GET /healthz` на порту `8093` и отвечает `200` с телом `ok`. Другие пути, включая `GET /readyz`, получают `404`. Живость не проверяет зависимости: их проверяет старт.

Лог пишется в stdout библиотекой `structlog`. Каждая строка это JSON с полями `ts` (UTC, RFC3339Nano), `level` (`debug`, `info`, `warn`, `error`), `service` (`daas-analyzer`) и `msg`.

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

`scripts/check-contracts.sh` читает `spec.lock`, при отсутствии каталога `spec/` клонирует тег `spec-v1.0` и проверяет, что HEAD равен коммиту из lock. Каталог `src/daas_analyzer/prompts` сравнивается побайтно с `docs/analyzer/prompts`. Файл `testdata/project_map.json` проверяется схемой `docs/contracts/llm/project_map.schema.json` (Draft 2020-12). Для схемы нужен пакет `jsonschema` из extra `dev`.

## Образ

Dockerfile multi-stage, базовый образ `python:3.12-slim`. Сборка ставит зависимости из `requirements.lock`, в том числе закреплённые версии tree-sitter. В runtime до смены пользователя выполняется `git config --system --add safe.directory '*'`. Процесс слушает от пользователя `daas` с uid 10001. `HEALTHCHECK` запрашивает `http://127.0.0.1:8093/healthz`.

```bash
docker buildx build --platform linux/amd64,linux/arm64 --output type=cacheonly .
```

Workflow `.github/workflows/ci.yml` повторяет lint, unit с порогом 80 процентов, сверку контракта и сборку образа. В job `unit` поднимается `postgres:16`.
