{{ config(materialized='view', schema='dm') }}

SELECT
    user_id,
    COUNT(*) AS post_count,
    SUM(LENGTH(body)) AS body_chars
FROM {{ ref('posts') }}
GROUP BY user_id
