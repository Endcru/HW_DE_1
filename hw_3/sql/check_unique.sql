SELECT date, article_title, COUNT(*) AS n_records
FROM ods.news
GROUP BY date, article_title
HAVING COUNT(*) > 1;