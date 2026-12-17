# Шаг documentation

- Роль: ANALYSIS
- Схема: [../../contracts/llm/documentation.schema.json](../../contracts/llm/documentation.schema.json)
- Потолок: 350000
- Пример: [../../contracts/llm/examples/documentation.json](../../contracts/llm/examples/documentation.json)
- Скилл: [../skills/russian-docs.md](../skills/russian-docs.md)

## Вход

Карта, модули, операции, интеграции, текст README. Не весь репозиторий.

## Правила

- Минимум один раздел `overview`.
- `slug` из латиницы, цифр и дефиса.
- `body_md` на русском. Код и идентификаторы можно оставлять как есть.
- Каждый раздел имеет хотя бы один `source_ref` на существующий путь из входа.
- Не больше 12 разделов.
- Диаграммы Mermaid допустимы, если они синтаксически простые: `flowchart` с id из латиницы.
- Не вставляй секреты и строки подключения с паролем.
