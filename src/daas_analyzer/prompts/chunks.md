# Шаг chunks

- Роль: ANALYSIS
- Схема: [../../contracts/llm/chunks.schema.json](../../contracts/llm/chunks.schema.json)
- Потолок: 100000
- Пример: [../../contracts/llm/examples/chunks.json](../../contracts/llm/examples/chunks.json)
- Скилл: [../skills/chunking.md](../skills/chunking.md)

## Вход

Список разделов: `slug` и длина `body_md` в символах. Список функций: путь и строки. Сам текст разделов модели можно не присылать повторно, если длина известна. Воркер вырезает текст сам.

## Правила

- `end_char` больше `start_char`, оба внутри длины раздела.
- Кусок документа не длиннее 1500 символов.
- Кусок кода не длиннее 200 строк.
- Пустые массивы допустимы. Тогда воркер нарежет сам.
