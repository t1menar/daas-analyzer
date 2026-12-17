# Шаг project_map

- Роль: ANALYSIS
- Схема: [../../contracts/llm/project_map.schema.json](../../contracts/llm/project_map.schema.json)
- Потолок: `DAAS_STEP_TOKEN_CEILING_PROJECT_MAP` (80000)
- Пример ответа: [../../contracts/llm/examples/project_map.json](../../contracts/llm/examples/project_map.json)

## Вход user

JSON с полями `repo_url`, `repo_path`, `target_branch`, `commit_sha`, `tree` (список путей, не больше 400), `readmes` (содержимое README, не больше 200 строк).

## Правила

- `name` - имя сервиса из каталога, не выдумывай новое.
- `description_ru` - 1-3 предложения, что делает сервис.
- `languages` - только языки, которые есть в дереве.
- `stack` - имя и версия из go.mod, package.json, pom.xml или requirements. Нет версии - пустая строка.
- `entrypoints` - пути `main` или аналогов.
- `unparsed_files` - пути с расширениями вне go, java, kt, py, ts, js, proto, yaml, yml, md. Не больше 50 путей.

Системный текст: [system.md](system.md).
