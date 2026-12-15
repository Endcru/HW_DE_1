DELETE FROM stg.news AS target
USING (VALUES %s) AS incoming(date, article_title)
WHERE target.date = incoming.date
  AND target.article_title = incoming.article_title