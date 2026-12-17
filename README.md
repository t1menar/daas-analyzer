# daas-analyzer

Сервис Documentation as a Service на Python 3.12. Он инициализирует и обновляет документацию репозитория, считает эмбеддинги и пишет индекс в Qdrant.

Этап S0 задаёт CI: линтеры, unit-тесты с порогом 80 процентов строк, сборка образа `linux/amd64` и `linux/arm64`, сверка промптов и примера `project_map` с тегом спеки. Воркер очередей, разбор tree-sitter и вызовы модели подключаются следующими задачами.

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
| `src/daas_analyzer/db` | запись документов, интеграций, чанков и шагов |
| `src/daas_analyzer/llm` | клиент модели и эмбеддинги |
| `src/daas_analyzer/git` | клон репозитория |
| `src/daas_analyzer/parsers` | tree-sitter и контракты исходников |
| `src/daas_analyzer/indexing` | запись в Qdrant |
| `src/daas_analyzer/prompts` | тексты промптов, побайтно как в спеке |
| `src/daas_analyzer/skills` | правила анализа |
| `src/daas_analyzer/config.py` | переменные окружения |
| `src/daas_analyzer/log.py` | структурный JSON-лог |

Сейчас процесс отвечает на `GET /healthz` телом `ok` и кодом 200. Порт `8093`. Другие пути получают 404. `GET /readyz`, конфиг и проверка `schema_migrations` в этот каркас не входят.

## Переменные окружения

Полный список задаёт `docs/config/env.md` репозитория `daas-infra`. Для будущего старта воркера обязательны `DAAS_ANALYZER_DATABASE_URL`, `DAAS_RABBITMQ_URL`, `DAAS_QDRANT_URL` и `DAAS_LLM_PROVIDER`. При `DAAS_LLM_PROVIDER=real` ещё нужны `DAAS_LLM_API_KEY` и `DAAS_LLM_BASE_URL`.

Процесс healthcheck эти переменные не читает и поднимается без них. В git попадают только имена переменных.

## Локальные проверки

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

Запуск процесса локально:

```bash
.venv/bin/python -m daas_analyzer.main
```

## Образ

Dockerfile multi-stage, базовый образ `python:3.12-slim`. Сборка ставит зависимости из `requirements.lock`, в том числе закреплённые версии tree-sitter. В runtime до смены пользователя выполняется `git config --system --add safe.directory '*'`. Процесс слушает от пользователя `daas` с uid 10001. `HEALTHCHECK` запрашивает `http://127.0.0.1:8093/healthz`.

```bash
docker buildx build --platform linux/amd64,linux/arm64 --output type=cacheonly .
```

Workflow `.github/workflows/ci.yml` собирает образ командой `docker buildx build --output type=cacheonly`.
