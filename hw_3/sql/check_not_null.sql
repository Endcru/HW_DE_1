SELECT id, date, article_title
FROM stg.news
WHERE COALESCE(date, '') = ''
   OR COALESCE(article_title, '') = '';