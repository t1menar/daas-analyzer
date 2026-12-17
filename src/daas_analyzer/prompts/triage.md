# Triage

- Роль: FAST
- Схема: [../../contracts/llm/triage.schema.json](../../contracts/llm/triage.schema.json)
- Потолок отдельным env не задан: вызов укладывается в таймаут FAST 45 с и не больше 8000 токенов оценки. Если оценка больше, класс принудительно `full_reanalysis` без вызова.
- Пример: [../../contracts/llm/examples/triage.json](../../contracts/llm/examples/triage.json)

## Вход

Список файлов со статусами и diff, обрезанный до 512 КиБ. Список текущих slug разделов.

## Правила

- `cosmetic`: правки комментариев, форматирования, текстов логов, без смены сигнатур и маршрутов.
- `local`: изменились тела функций, маршруты те же, затронутые slug перечислены.
- `structural`: появились или исчезли маршруты, клиенты, топики, таблицы.
- `full_reanalysis`: затронуто больше половины разделов или diff не позволяет назвать slug.
- `affected_sections` пуст только для `cosmetic` и `full_reanalysis`.
