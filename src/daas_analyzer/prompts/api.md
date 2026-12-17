# Шаг api

- Роль: ANALYSIS
- Схема: [../../contracts/llm/api.schema.json](../../contracts/llm/api.schema.json)
- Потолок: 150000
- Пример: [../../contracts/llm/examples/api.json](../../contracts/llm/examples/api.json)

## Вход

Факты tree-sitter и разобранные OpenAPI, proto и AsyncAPI. Поля факта: `path`, `start_line`, `end_line`, `symbol`, `kind`. Плюс список `unparsed_files` с усечённым текстом до 400 строк.

## Правила

- Операция попадает в ответ, только если есть факт парсера или контракт.
- `kind=http`: method - глагол, `path_or_name` - путь.
- `kind=grpc`: method - полное имя `package.Service/Method`.
- `kind=broker`: method - `publish` или `consume`, `path_or_name` - имя топика или очереди.
- `summary_ru` - одна фраза.
- `contracts` перечисляет файлы контрактов, которые распарсились. Содержимое файла в этот JSON не копируется.
