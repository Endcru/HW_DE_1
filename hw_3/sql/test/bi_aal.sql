-- Сверка KPI дашборда с SQL (фильтр тикера AAL)
SELECT SUM(news_count) AS news_count,
       SUM(with_article_count) AS with_article_count,
       ROUND(
           SUM(with_article_count)::numeric
           / NULLIF(SUM(news_count), 0),
           4
       ) AS article_share
FROM dm.news_daily
WHERE stock_symbol = 'AAL'
  AND trade_date >= DATE '2023-11-01'
  AND trade_date < DATE '2024-01-01';
