-- Гранулярность: календарный день × тикер.
-- Источник: очищенные новости ODS. Без тикера в витрину не включаем.
select
    date::date as trade_date,
    stock_symbol,
    count(*) as news_count,
    count(article) as with_article_count,
    count(*) filter (
        where coalesce(lsa_summary, luhn_summary, textrank_summary, lexrank_summary) is not null
    ) as with_summary_count,
    count(distinct nullif(publisher, '')) as unique_publishers
from {{ source('ods', 'news') }}
where stock_symbol is not null
  and stock_symbol <> ''
group by
    date::date,
    stock_symbol
