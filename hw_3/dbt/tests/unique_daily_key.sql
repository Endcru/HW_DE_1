-- Нарушение составного ключа витрины день × тикер.
select trade_date, stock_symbol
from {{ ref('news_daily') }}
group by trade_date, stock_symbol
having count(*) > 1
