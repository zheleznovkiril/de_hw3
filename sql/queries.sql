--SCD2
SELECT b.batch_id,
	b.dag_id,
	b.run_id,
	b.observed_at,
    COUNT(p.post_id) AS new_versions,
    b.applied_at IS NOT NULL AS applied
FROM stg.post_batches b
	LEFT JOIN stg.posts p
		ON b.batch_id = p.batch_id
GROUP BY b.batch_id
ORDER BY b.batch_id;

--всего строк и уникальных постов
--stg
SELECT
    COUNT(*) AS stg_versions,
    COUNT(DISTINCT post_id) AS stg_unique_ids
FROM stg.posts;

--всего строк и уникальных постов
--ods
SELECT
    COUNT(*) AS ods_versions,
    COUNT(DISTINCT post_id) AS stg_unique_ids
FROM ods.posts;

-- пример измененных строк
WITH history AS (
    SELECT
    	p.batch_id,
    	p.post_id,
    	p.title,
    	b.observed_at AS valid_from,
        LEAD(b.observed_at) OVER (PARTITION BY p.post_id ORDER BY p.batch_id) AS valid_to
    FROM stg.posts p
    	JOIN stg.post_batches b
    		ON b.batch_id = p.batch_id
)
SELECT batch_id, post_id, title, valid_from, valid_to, valid_to IS NULL AS is_current
FROM history
WHERE post_id IN (
    SELECT post_id
    FROM stg.posts
    GROUP BY post_id
    HAVING COUNT(*) > 1
    ORDER BY post_id
    LIMIT 3
)
ORDER BY post_id, batch_id;