-- строки витрины
SELECT 
    user_id, 
    post_count, 
    body_chars
FROM dm.posts_by_user
ORDER BY user_id;

-- до и после повторного запуска dag'а
SELECT 
    COUNT(*) AS rows, 
    COUNT(DISTINCT user_id) AS unique_users,
    SUM(post_count) AS posts, 
    SUM(body_chars) AS chars
FROM dm.posts_by_user;

-- сверка по одному юзеру
SELECT 
    SUM(post_count) AS posts,
    ROUND(SUM(body_chars) / NULLIF(SUM(post_count), 0), 2) AS avg_body_chars
FROM dm.posts_by_user
WHERE user_id = 1;

-- пересчет из одс для сверки
SELECT 
    COUNT(*) AS posts,
     ROUND(AVG(LENGTH(body)), 2) AS avg_body_chars
FROM ods.posts
WHERE user_id = 1;
