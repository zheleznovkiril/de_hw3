WITH cte_1 AS (
    SELECT COALESCE(SUM(post_count), 0) AS posts,
        COALESCE(SUM(body_chars), 0) AS chars
    FROM {{ ref('posts_by_user') }}
), 
cte_2 AS (
    SELECT COUNT(*) AS posts,
        COALESCE(SUM(LENGTH(body)), 0) AS chars
    FROM {{ ref('posts') }}
)
SELECT c1.*
FROM cte_1 c1
    CROSS JOIN cte_2 c2
WHERE c1.posts <> c2.posts OR c1.chars <> c2.chars
