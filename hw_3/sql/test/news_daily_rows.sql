-- Строки витрины dm.news_daily (ключ + метрики)
SELECT trade_date, stock_symbol, news_count, with_article_count,
       with_summary_count, unique_publishers
FROM dm.news_daily
ORDER BY news_count DESC
LIMIT 10;
