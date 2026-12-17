# Шаг modules

- Роль: ANALYSIS
- Схема: [../../contracts/llm/modules.schema.json](../../contracts/llm/modules.schema.json)
- Потолок: 120000
- Пример: [../../contracts/llm/examples/modules.json](../../contracts/llm/examples/modules.json)

## Вход

`commit_sha`, результат шага project_map, список каталогов первого и второго уровня внутри `repo_path`.

## Правила

- Один модуль - один каталог.
- `summary_ru` говорит, за что каталог отвечает, без пересказа файлов по одному.
- `depends_on` - имена других модулей этого же ответа, не внешние сервисы.
- Не создавай модуль для каталога без исходников, если там только тесты. Тестовый каталог можно описать одной строкой «тесты».
