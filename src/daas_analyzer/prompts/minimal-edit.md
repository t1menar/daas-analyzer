# Minimal-edit

- Роль: ANALYSIS
- Схема: [../../contracts/llm/minimal_edit.schema.json](../../contracts/llm/minimal_edit.schema.json)
- Потолок: тот же, что у шага documentation, но в запрос входят только перечисленные разделы.
- Пример: [../../contracts/llm/examples/minimal_edit.json](../../contracts/llm/examples/minimal_edit.json)

## Вход

Текущий Markdown разделов из triage и diff этих файлов.

## Правила

- Верни только перечисленные slug. Новый slug не добавляй.
- Сохрани структуру заголовков, если diff её не ломает.
- Обнови `source_refs` под новые строки.
- Текст остаётся русским.
- Не переписывай раздел, которого нет во входе.
