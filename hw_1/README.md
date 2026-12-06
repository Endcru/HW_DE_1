# ДЗ-1

**Выполнено Константиновым Никитой Дмитриевичем**

## Данные

Был взят датасет FNSPID от Zihan1004 на huggingface https://huggingface.co/datasets/Zihan1004/FNSPID. Тип источника локальный файл

Данный источник был взят так как данный источник используется в моей ВКР. Источник используется для обучения нейросети для предсказания изменения цены акции по новостям. 

## Описание данных

Путь в репозитории data/nasdaq_exteral_data.csv

nasdaq_exteral_data.csv — это лента финансовых новостей: одна строка, одна статья. В файле 15 549 299 строк.

## Таблица данных источника

| Поле | Смысл | Тип |
|---|---|---|
| `Unnamed: 0` | номер строки (`0.0`, `1.0`, …) | float |
| `Date` | время публикации, `YYYY-MM-DD HH:MM:SS UTC` | string |
| `Article_title` | заголовок | string |
| `Stock_symbol` | тикер акции | string |
| `Url` | ссылка на статью | string |
| `Publisher` | источник или имя автора | string |
| `Author` | автор | string |
| `Article` | текст статьи | string |
| `Lsa_summary` | саммари LSA | string |
| `Luhn_summary` | саммари Luhn | string |
| `Textrank_summary` | саммари TextRank | string |
| `Lexrank_summary` | саммари LexRank | string |

## Пример строки

0.0, 2023-12-16 23:00:00 UTC, Interesting A Put And Call Options For August 2024, A, https://www.nasdaq.com/articles/interesting-a-put-and-call-options-for-august-2024, , , Investors in Agilent Technologies, Inc. (Symbol: A) saw new options begin trading this week, for the August 2024 expiration. ...

## Схема целевой таблицы 

| Поле | Смысл | Тип |
|---|---|---|
| `id` | ключ | serial |
| `date` | время публикации | timestamp |
| `article_title` | заголовок | text |
| `stock_symbol` | тикер акции | varchar(32) |
| `url` | ссылка на статью | text |
| `publisher` | источник или имя автора | text |
| `author` | автор | text |
| `article` | текст статьи | text |
| `lsa_summary` | саммари LSA | text |
| `luhn_summary` | саммари Luhn | text |
| `textrank_summary` | саммари TextRank | text |
| `lexrank_summary` | саммари LexRank | text |
| `loaded_at` | время загрузки строки в базу | timestamp |

## Архитектурный пайплайн 

Локальный CSV попадает в MinIO как сырой файл, оттуда ноутбук читает его обратно, приводит поля и пишет строки в Postgres.

![Архитектура пайплайна](img/diagram.png)

## Как запустить

1. Выполните git clone main ветки репозитория 

```bash
git clone https://github.com/Endcru/HW_DE_1.git
```

2. Скачайте nasdaq_exteral_data.csv из https://huggingface.co/datasets/Zihan1004/FNSPID  и положите в папку /data

3. Скопируйте .env.example в .env и задайте по желанию собственные значения

```bash
cp .env.example .env
```

4. поднимите нужные инструменты через Docker compose

```bash
docker compose up -d
```

5. Создайте .venv окружение для jupiter notebook

```bash
python3 -m venv .venv
```

6. Используйте это окружение как Kernel для ноутбуке /notebooks/etl.ipynb

7. Запустите выполнение всех ячеек в ноутбуке

## Результаты 

![Вывод последней ячейки ноутбука с результатом](img/result.png)

Разница в количестве строк в БД 12480048 и в изначальной csv 15549299 связана с тем что в изначальном файле есть повторы по парам date и article_title, которые мы в данном случае считаем уникальных ключом для получения индепотентности