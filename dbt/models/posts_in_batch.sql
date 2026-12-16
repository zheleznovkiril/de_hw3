{{ config(materialized='ephemeral') }}

SELECT DISTINCT
    p.post_id,
    p.user_id,
    p.title,
    p.body,
    b.observed_at AS valid_from
FROM {{ source('stg', 'posts') }} p
    JOIN {{ source('stg', 'post_batches') }} b 
        ON p.batch_id = b.batch_id
WHERE p.batch_id = {{ env_var('POST_BATCH_ID', '0') | int }}
  AND b.applied_at IS NULL
