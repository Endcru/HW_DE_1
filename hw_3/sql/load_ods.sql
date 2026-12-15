INSERT INTO ods.news (
    date, article_title, stock_symbol, url, publisher, author,
    article, lsa_summary, luhn_summary, textrank_summary, lexrank_summary
)
SELECT
    to_timestamp(date, 'YYYY-MM-DD HH24:MI:SS "UTC"'),
    article_title,
    NULLIF(stock_symbol, ''),
    NULLIF(url, ''),
    NULLIF(publisher, ''),
    NULLIF(author, ''),
    NULLIF(article, ''),
    NULLIF(lsa_summary, ''),
    NULLIF(luhn_summary, ''),
    NULLIF(textrank_summary, ''),
    NULLIF(lexrank_summary, '')
FROM stg.news
ON CONFLICT (date, article_title) DO NOTHING;