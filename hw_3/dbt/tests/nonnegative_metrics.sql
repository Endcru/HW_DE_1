select *
from {{ ref('news_daily') }}
where news_count <= 0
   or with_article_count < 0
   or with_summary_count < 0
   or unique_publishers < 0
   or with_article_count > news_count
   or with_summary_count > news_count
