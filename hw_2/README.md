# ДЗ-2. Airflow для пайплайна новостей

**Выполнено Константиновым Никитой Дмитриевичем**

## Задача и связь с ДЗ1

ДЗ1 загружало ленту финансовых новостей FNSPID из локального CSV в MinIO и затем в Postgres. Описание и код первой сдачи: [hw_1/README.md](../hw_1/README.md).

ДЗ2 не меняет источник и инструменты. Тот же путь разложен на задачи Airflow и на два слоя в Postgres. Полный файл на 22 ГБ и поэтому вместо него взяты две фиксированные выборки по 100 строк.

## Источник

Тип источника — локальные CSV, те же поля, что в ДЗ1.

| Файл | Параметр DAG `batch_id` | Строк |
|---|---|---|
| `sample_data/news_2023-12.csv` | `news_2023_12` | 100 |
| `sample_data/news_2023-11.csv` | `news_2023_11` | 100 |

Декабрьский файл - `sample_data/news_2023-12.csv`. Ноябрьский - `sample_data/news_2023-11.csv`.

### Поля источника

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

Пример первой строки декабря, файл `sample_data/news_2023-12.csv`:

```csv
Unnamed: 0,Date,Article_title,Stock_symbol,Url,Publisher,Author,Article,Lsa_summary,Luhn_summary,Textrank_summary,Lexrank_summary
0.0,2023-12-16 23:00:00 UTC,Interesting A Put And Call Options For August 2024,A,https://www.nasdaq.com/articles/interesting-a-put-and-call-options-for-august-2024,,,"Investors in Agilent Technologies, Inc. (Symbol: A) saw new options begin trading this week, for the August 2024 expiration. One of the key inputs that goes into the price an option buyer is willing to pay, is the time value, so with 241 days until expiration the newly trading contracts represent a possible opportunity for sellers of puts or calls to achieve a higher premium than would be available for the contracts with a closer expiration. At Stock Options Channel, our YieldBoost formula has looked up and down the A options chain for the new August 2024 contracts and identified one put and one call contract of particular interest.
The put contract at the $125.00 strike price has a current bid of $4.50. If an investor was to sell-to-open that put contract, they are committing to purchase the stock at $125.00, but will also collect the premium, putting the cost basis of the shares at $120.50 (before broker commissions). To an investor already interested in purchasing shares of A, that could represent an attractive alternative to paying $138.99/share today.
Because the $125.00 strike represents an approximate 10% discount to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the put contract would expire worthless. The current analytical data (including greeks and implied greeks) suggest the current odds of that happening are 77%. Stock Options Channel will track those odds over time to see how they change, publishing a chart of those numbers on our website under the contract detail page for this contract. Should the contract expire worthless, the premium would represent a 3.60% return on the cash commitment, or 5.45% annualized — at Stock Options Channel we call this the YieldBoost.
Below is a chart showing the trailing twelve month trading history for Agilent Technologies, Inc., and highlighting in green where the $125.00 strike is located relative to that history:
Turning to the calls side of the option chain, the call contract at the $150.00 strike price has a current bid of $8.10. If an investor was to purchase shares of A stock at the current price level of $138.99/share, and then sell-to-open that call contract as a ""covered call,"" they are committing to sell the stock at $150.00. Considering the call seller will also collect the premium, that would drive a total return (excluding dividends, if any) of 13.75% if the stock gets called away at the August 2024 expiration (before broker commissions). Of course, a lot of upside could potentially be left on the table if A shares really soar, which is why looking at the trailing twelve month trading history for Agilent Technologies, Inc., as well as studying the business fundamentals becomes important. Below is a chart showing A's trailing twelve month trading history, with the $150.00 strike highlighted in red:
Considering the fact that the $150.00 strike represents an approximate 8% premium to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the covered call contract would expire worthless, in which case the investor would keep both their shares of stock and the premium collected. The current analytical data (including greeks and implied greeks) suggest the current odds of that happening are 53%. On our website under the contract detail page for this contract, Stock Options Channel will track those odds over time to see how they change and publish a chart of those numbers (the trading history of the option contract will also be charted). Should the covered call contract expire worthless, the premium would represent a 5.83% boost of extra return to the investor, or 8.83% annualized, which we refer to as the YieldBoost.
The implied volatility in the put contract example is 32%, while the implied volatility in the call contract example is 29%.
Meanwhile, we calculate the actual trailing twelve month volatility (considering the last 251 trading day closing values as well as today's price of $138.99) to be 27%. For more put and call options contract ideas worth looking at, visit StockOptionsChannel.com.
Top YieldBoost Calls of Stocks Analysts Like »
Also see:
 Canadian Stocks Crossing Below Their 200 Day Moving Avg
 Funds Holding SNUG
 CCE Insider Buying
The views and opinions expressed herein are the views and opinions of the author and do not necessarily reflect those of Nasdaq, Inc.","Because the $125.00 strike represents an approximate 10% discount to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the put contract would expire worthless. Of course, a lot of upside could potentially be left on the table if A shares really soar, which is why looking at the trailing twelve month trading history for Agilent Technologies, Inc., as well as studying the business fundamentals becomes important. Below is a chart showing A's trailing twelve month trading history, with the $150.00 strike highlighted in red: Considering the fact that the $150.00 strike represents an approximate 8% premium to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the covered call contract would expire worthless, in which case the investor would keep both their shares of stock and the premium collected.","The current analytical data (including greeks and implied greeks) suggest the current odds of that happening are 77%. Below is a chart showing the trailing twelve month trading history for Agilent Technologies, Inc., and highlighting in green where the $125.00 strike is located relative to that history: Turning to the calls side of the option chain, the call contract at the $150.00 strike price has a current bid of $8.10. The current analytical data (including greeks and implied greeks) suggest the current odds of that happening are 53%.","Below is a chart showing the trailing twelve month trading history for Agilent Technologies, Inc., and highlighting in green where the $125.00 strike is located relative to that history: Turning to the calls side of the option chain, the call contract at the $150.00 strike price has a current bid of $8.10. Below is a chart showing A's trailing twelve month trading history, with the $150.00 strike highlighted in red: Considering the fact that the $150.00 strike represents an approximate 8% premium to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the covered call contract would expire worthless, in which case the investor would keep both their shares of stock and the premium collected. On our website under the contract detail page for this contract, Stock Options Channel will track those odds over time to see how they change and publish a chart of those numbers (the trading history of the option contract will also be charted).","At Stock Options Channel, our YieldBoost formula has looked up and down the A options chain for the new August 2024 contracts and identified one put and one call contract of particular interest. Should the contract expire worthless, the premium would represent a 3.60% return on the cash commitment, or 5.45% annualized — at Stock Options Channel we call this the YieldBoost. Below is a chart showing A's trailing twelve month trading history, with the $150.00 strike highlighted in red: Considering the fact that the $150.00 strike represents an approximate 8% premium to the current trading price of the stock (in other words it is out-of-the-money by that percentage), there is also the possibility that the covered call contract would expire worthless, in which case the investor would keep both their shares of stock and the premium collected."
```

## Слои

Гранулярность обоих слоёв — одна новость.

### MinIO, сырой файл

Бакет `landing-zone`. Сюда DAG кладёт CSV выбранного пакета. Повтор того же `batch_id` перезаписывает тот же объект, а не создаёт второй.

### `stg.news`, сырые строки

Назначение: сохранить строки файла до приведения типов. Отдельного ключа пакета в таблице нет: пакет задаётся параметром запуска и именем объекта в MinIO. Первичный ключ - `id`.

| Поле | Смысл | Тип |
|---|---|---|
| `id` | ключ строки | serial |
| `unnamed_0` | номер строки из файла (`0.0`, `1.0`, …) | text |
| `date` | время публикации, как в CSV | text |
| `article_title` | заголовок | text |
| `stock_symbol` | тикер акции | text |
| `url` | ссылка на статью | text |
| `publisher` | источник или имя автора | text |
| `author` | автор | text |
| `article` | текст статьи | text |
| `lsa_summary` | саммари LSA | text |
| `luhn_summary` | саммари Luhn | text |
| `textrank_summary` | саммари TextRank | text |
| `lexrank_summary` | саммари LexRank | text |
| `loaded_at` | время загрузки строки в базу | timestamp |

Обновление: перед вставкой удаляются строки с теми же `date` и `article_title`, затем вставляются строки текущего файла. Повтор пакета не накапливает копии в `stg`.

### `ods.news`, очищенные строки

Назначение: новости с приведёнными типами. Пустая строка из CSV превращается в `NULL`. Колонка `unnamed_0` в этот слой не переносится. Первичный ключ — `id`.

| Поле | Смысл | Тип |
|---|---|---|
| `id` | ключ строки | serial |
| `date` | время публикации | timestamp NOT NULL |
| `article_title` | заголовок | text NOT NULL |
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

Ключ: `UNIQUE (date, article_title)`.

Обновление: `INSERT … ON CONFLICT (date, article_title) DO NOTHING`. Уже существующая новость не дублируется и не перезаписывается.

## Как устроен инкремент

Инкремент сделан на переходе в `ods`, а не полной перезаписью таблицы.

- Ключ изменения: `(date, article_title)`.
- Граница отбора: параметр DAG `batch_id`. Один запуск обрабатывает один файл.
- Прогресс: строки, которые уже лежат в `ods.news`. Новый пакет добавляет только те пары даты и заголовка, которых ещё нет.
- Обновления одной и той же новости: повтор с тем же ключом пропускается. Текст уже записанной строки не меняется.
- Опоздавшие записи и удаления: исходные файлы append-only, обратных удалений в них нет. Запись со старой датой попадёт в `ods` только если этой пары ключа ещё не было.

Такой подход был выбран так как эти данные собираются для обучения нейросети, данные по той же дате и названию статьи не нужны, так как это смысловой дубль и при обучение может ухадшить результат так как продублирует событие. При этом так как это исторические данные у них не будет обновления и поэтому нет смысла добвалять обновление по ключу, кроме того такое обновление не имеет смысл, так как нейросеть мы хотим обучать на одних и тех же данных, разве что увеличивая их количество, а не меняя одну версию на другую. 

## Архитектура

Порядок выполненых прогонов в `evidence/`: сначала `news_2023_11`, затем `news_2023_12`, затем повтор `news_2023_12`.

```text
sample_data/news_2023-11.csv
        │  batch_id=news_2023_11
        ▼
MinIO landing-zone/news/incoming/news_2023_11.csv
        │
        ▼
stg.news          сырой текст
        │
        ▼
ods.news          timestamp, NULL вместо пустых строк, уникальный ключ
        │
        ▼
check_quality     пустые обязательные поля и повторы ключа
```

Второй файл идёт по той же цепочке с `batch_id=news_2023_12`.

DAG `news_etl`:

```text
upload_to_minio → load_stg → load_ods → check_quality
```

## Запуск

Клонирование репозитория

Из каталога `hw_2`:

```bash
cp .env.example .env
docker compose up -d --build
```

Адреса и пароли берутся из `.env`

Airflow: `http://localhost:${AIRFLOW_PORT}`, пользователь `AIRFLOW_ADMIN_USER`, пароль `AIRFLOW_ADMIN_PASSWORD`.

В UI Airflow запустить DAG `news_etl` с параметром `batch_id`.

## Команды чтения результата каждого слоя

Число строк и уникальность ключа в очищенном слое:

```sql
SELECT COUNT(*) AS ods_rows,
       COUNT(DISTINCT (date, article_title)) AS ods_unique
FROM ods.news;
```

Сырой слой:

```sql
SELECT COUNT(*) AS stg_rows FROM stg.news;
```

Проверки качества теми же запросами, что выполняет DAG:

```bash
-- check_not_null.sql: пустой результат значит, что обязательные поля заполнены
-- check_unique.sql: пустой результат значит, что повторов ключа нет
```

Файлы запросов: [sql/check_not_null.sql](sql/check_not_null.sql), [sql/check_unique.sql](sql/check_unique.sql).

## Повторный запуск

Три прогона из `evidence/`, все задачи `SUCCESS`. В логе `Stg rows` - сколько строк текущего файла записано в `stg`. В логе `Ods inserted` - сколько новых ключей реально добавлено в `ods`. Возвращаемое значение `load_ods` равно числу строк файла и на повторе остаётся 100.

В ноябрьском файле 100 строк и 98 различных пар `(date, article_title)`, в декабрьском - 100 строк и 99 пар. Повторы ключа внутри файла в `ods` не попадают.

| Запуск | `run_id` | `batch_id` | Строк файла в `stg` | Вставлено в `ods` | `ods` после запуска |
|---|---|---|---:|---:|---:|
| 1, ноябрь | `manual__2026-12-06T20:25:32+00:00` | `news_2023_11` | 100 | 98 | 98 |
| 2, декабрь | `manual__2026-12-06T20:25:37+00:00` | `news_2023_12` | 100 | 99 | 197 |
| 3, повтор декабря | `manual__2026-12-06T20:27:33+00:00` | `news_2023_12` | 100 | 0 | 197 |

Повтор декабря не добавил строк: `Ods inserted=0`, в `ods` осталось 197 строк и 197 уникальных ключей. Ограничение `UNIQUE (date, article_title)` не даёт повтору ключа остаться в таблице, а `check_quality` на всех трёх прогонах завершился строкой `Verified file=100`.

Повтор декабря `manual__2026-12-06T20:27:33+00:00` до намеренного нарушения: все четыре задачи зелёные.

![Граф успешного повтора декабря](<img/Снимок экрана Airflow Graph.png>)

Логи:

- ноябрь: [upload_to_minio](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_32+00_00_task_id=upload_to_minio_attempt=1.log), [load_stg](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_32+00_00_task_id=load_stg_attempt=1.log), [load_ods](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_32+00_00_task_id=load_ods_attempt=1.log), [check_quality](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_32+00_00_task_id=check_quality_attempt=1.log)
- декабрь: [upload_to_minio](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_37+00_00_task_id=upload_to_minio_attempt=1.log), [load_stg](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_37+00_00_task_id=load_stg_attempt=1.log), [load_ods](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_37+00_00_task_id=load_ods_attempt=1.log), [check_quality](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_25_37+00_00_task_id=check_quality_attempt=1.log)
- повтор декабря: [upload_to_minio](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_27_33+00_00_task_id=upload_to_minio_attempt=1.log), [load_stg](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_27_33+00_00_task_id=load_stg_attempt=1.log), [load_ods](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_27_33+00_00_task_id=load_ods_attempt=1.log), [check_quality](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_27_33+00_00_task_id=check_quality_attempt=1.log)

## Проверки качества

В DAG две проверки, обе роняют задачу `check_quality`, если запрос вернул строки.

1. Обязательность: `sql/check_not_null.sql`. В `stg.news` не должно быть пустых `date` и `article_title`.
2. Уникальность: `sql/check_unique.sql`. В `ods.news` пара `(date, article_title)` не повторяется.

Хоть проверка уникальности в данных момент и неможет быть нарушена из-за ограничений таблицы, однако в случае новой миграции таблицы или иного изменения в коде, это нарушение может появиться. А потому оставить эту проверку целесообразно. 

Успешный прогон: оба запроса возвращают ноль строк, задача зелёная. Так завершились все три `check_quality` из `evidence/`: в логе строка `Verified file=100`, затем `Marking task as SUCCESS`.

Нарушение показано на повторе декабря. В `stg.news` вставлена строка с пустыми `date` и `article_title`, затем перезапущена только задача `check_quality`. Остальные задачи этого прогона не перезапускались. Первые две попытки ушли в retry (как прописано в настройках дага), третья стала `FAILED`:

```text
ValueError: Проверка не прошла: file=100 expected=100 empty_required=1 duplicates=0
```

Лог: [check_quality, attempt 4](evidence/dag_id=news_etl_run_id=manual__2026-12-06T20_27_33+00_00_task_id=check_quality_attempt=4.log).

На графе красная только `check_quality`, предыдущие задачи этого прогона остались зелёными.

![Граф с упавшей check_quality](<img/Снимок экрана Airflow Graph Failed.png>)

Лог упавшей попытки во вкладке Logs:

![Лог упавшей check_quality](<img/Снимок экрана Airflow.png>)

## Дополнения

SCD2 и dbt не делались.
