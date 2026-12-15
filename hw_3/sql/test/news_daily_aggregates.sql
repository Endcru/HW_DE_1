-- Агрегаты витрины
SELECT COUNT(*) AS news_daily_rows,
       SUM(news_count) AS news_total,
       COUNT(DISTINCT stock_symbol) AS tickers
FROM dm.news_daily;
