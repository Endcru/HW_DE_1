# ДЗ-3. Аналитическая витрина и дашборд

**Выполнено Константиновым Никитой Дмитриевичем**

## Задача и связь с ДЗ2

ДЗ3 продолжает тот же пайплайн новостей FNSPID, что и [ДЗ2](../hw_2/README.md): данные не заменяются. В hw_3 сохранён контур Airflow → MinIO → `stg.news` → `ods.news`, а поверх `ods.news` добавлены витрина `dm.news_daily` (dbt) и дашборд в Apache Superset.

Также для визуализации в данных удалена часть (треть) текстов новостей (в выборке 2 дз они есть у всех, однако в оригинальном датасете есть много пропусков текста новости).

## Потребитель и вопросы

Потребитель — студент работающий над ВКР и изучающий как распределены новости по дням, их количество и есть ли текст в новости.

Вопросы:

1. По каким тикерам (кодам акций) больше всего новостей за период?
2. Как меняется число публикаций по дням?
3. Какая доля новостей идёт с заполненным текстом статьи?

## Проект витрины

| Свойство | Значение |
|---|---|
| Гранулярность | одна строка = один тикер + один календарный день |
| Ключ | `(trade_date, stock_symbol)` |
| Измерения | `trade_date`, `stock_symbol` |
| Показатели | `news_count`, `with_article_count`, `with_summary_count`, `unique_publishers` |
| Включение | только строки `ods.news` с непустым `stock_symbol` |
| Исключение | новости без тикера |
| Правила | день = `date::date`; `news_count = COUNT(*)`; «с текстом» = `article IS NOT NULL`; «с саммари» = хотя бы одно из четырёх саммари не `NULL` |

Логическая модель — широкая агрегированная таблица день-тикер.

Физическое представление — **table** в схеме `dm`. Таблица удобна для BI. Обновление — полный пересчёт через `dbt build`.

## Архитектура

```text
sample_data/*.csv
        │  Airflow DAG news_etl
        ▼
MinIO landing-zone/news/incoming/{batch_id}.csv
        │
        ▼
stg.news
        │
        ▼
ods.news
        │  dbt model news_daily
        ▼
dm.news_daily
        │  setup_bi.py
        ▼
Superset dashboard hw3-news
```

## Запуск

### 1. Стенд ДЗ2: Postgres, MinIO, Airflow

Из каталога `hw_3`:

```bash
cp .env.example .env
docker compose up -d --build
```

Адреса и пароли берутся из `.env`.

- Airflow: `http://localhost:${AIRFLOW_PORT}`, пользователь `AIRFLOW_ADMIN_USER`, пароль `AIRFLOW_ADMIN_PASSWORD`
- Postgres: `localhost:${POSTGRES_PORT}`, база `POSTGRES_DB`, пользователь `POSTGRES_USER`
- MinIO API: `localhost:${MINIO_API_PORT}`, консоль: `localhost:${MINIO_CONSOLE_PORT}`

В UI снять DAG `news_etl` с паузы и прогнать оба пакета: `news_2023_11`, затем `news_2023_12`.

### 2. Витрина dbt

```bash
docker compose build tools
docker compose run --rm tools dbt build
```

Успешное построение витрины `dm.news_daily` (91 строка) и все 6 тестов:

![Успешный dbt build](img/dbt.png)

### 3. Superset

```bash
docker compose build superset
docker compose run --rm superset-init
docker compose up -d superset
docker compose exec superset python /app/course_scripts/setup_bi.py
```

- Superset: `http://localhost:${SUPERSET_PORT}`, пользователь `SUPERSET_ADMIN_USERNAME`, пароль `SUPERSET_ADMIN_PASSWORD`
- Дашборд: `http://localhost:${SUPERSET_PORT}/superset/dashboard/hw3-news/`
- BI в PostgreSQL читает как `bi_reader` / `bi_password`

## Результат витрины

В ODS 197 уникальных новостей с тикером, в `dm.news_daily` 91 строка, `SUM(news_count) = 197`.

Запросы: [sql/test/news_daily_rows.sql](sql/test/news_daily_rows.sql), [sql/test/news_daily_aggregates.sql](sql/test/news_daily_aggregates.sql). Сверка числа новостей с ODS — в тесте [dbt/tests/reconcile_news_count.sql](dbt/tests/reconcile_news_count.sql).

```bash
docker compose run --rm tools \
  python /app/scripts/sql.py --file /app/sql/test/news_daily_rows.sql

docker compose run --rm tools \
  python /app/scripts/sql.py --file /app/sql/test/news_daily_aggregates.sql
```

Строки витрины:

![Строки dm.news_daily](img/news_daily_rows.png)

Итоги по ветрине: `91` строк, `197` новостей, `10` тикеров:

![Агрегаты dm.news_daily](img/news_daily_aggr.png)

Повтор `dbt build` пересоздаёт `dm.news_daily` с тем же числом строк, если новые данные не были добавлены в `ods.news`:

![Повтор dbt build и те же агрегаты](img/dbt_build_second.png)

## Дашборд

Dataset: `dm.news_daily`. Метрики:

| Имя | Выражение | Смысл |
|---|---|---|
| `news_count` | `SUM(news_count)` | число новостей |
| `with_article_count` | `SUM(with_article_count)` | новости с текстом |
| `article_share` | `SUM(with_article_count) / NULLIF(SUM(news_count), 0)` | доля с текстом |

Карточки: KPI числа новостей, KPI новостей с текстом, KPI доли с текстом, линия по дням, столбцы по тикерам. Фильтры: **Период** и **Тикер**.

Дашборд без фильтра по тикеру:

![Дашборд hw3-news](img/dashboard.png)

Тот же дашборд с фильтром **Тикер** = `AAL` (KPI и графики меняются):

![Дашборд с фильтром AAL](img/dashboard_filter.png)

## Проверки качества

Проверки ODS выполняет DAG `check_quality` (как в ДЗ2): [sql/check_not_null.sql](sql/check_not_null.sql), [sql/check_unique.sql](sql/check_unique.sql).

Автоматические проверки витрины dbt:

1. Ключ/обязательность: [dbt/models/schema.yml](dbt/models/schema.yml) и [dbt/tests/unique_daily_key.sql](dbt/tests/unique_daily_key.sql)
2. Сверка показателя: [dbt/tests/reconcile_news_count.sql](dbt/tests/reconcile_news_count.sql) - `SUM(news_count)` витрины равен числу строк ODS с тикером
3. Дополнительно: [dbt/tests/nonnegative_metrics.sql](dbt/tests/nonnegative_metrics.sql) - проверка что значения не уходят в неправильные деапазоны

```bash
docker compose run --rm tools dbt test
```

Сверка KPI дашборда с SQL при тех же фильтрах (тикер `AAL`, период ноябрь–декабрь 2023): [sql/test/bi_aal.sql](sql/test/bi_aal.sql).

```bash
docker compose run --rm tools \
  python /app/scripts/sql.py --file /app/sql/test/bi_aal.sql
```

![Сверка SQL для тикера AAL](img/bi_aal_sql.png)

Значения совпадают, а значит всё отображается верно