-- Сверка суммы новостей витрины с ODS при том же фильтре по тикеру.
with actual as (
    select sum(news_count) as news_count
    from {{ ref('news_daily') }}
),
expected as (
    select count(*) as news_count
    from {{ source('ods', 'news') }}
    where stock_symbol is not null
      and stock_symbol <> ''
)
select a.*
from actual a
join expected e on true
where a.news_count is distinct from e.news_count
