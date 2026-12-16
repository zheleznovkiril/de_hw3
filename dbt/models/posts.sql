{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='post_id',
    full_refresh=false,
    indexes=[{'columns': ['post_id'], 'unique': true}],
    post_hook="
        UPDATE {{ source('stg', 'post_batches') }}
        SET applied_at = CURRENT_TIMESTAMP
        WHERE batch_id = {{ env_var('POST_BATCH_ID', '0') | int }}
          AND applied_at IS NULL
    "
) }}

SELECT post_id, user_id, title, body, valid_from
FROM {{ ref('posts_in_batch') }}
