import logging
import os
import random
from io import StringIO
import pandas as pd
import psycopg2
import requests
from airflow.exceptions import AirflowFailException


API_URL = "https://jsonplaceholder.typicode.com/posts"
logger = logging.getLogger(__name__)


def connect():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"]
    )


def extract_posts():
    try:
        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()
        raw = response.json()
        if not isinstance(raw, list):
            raise ValueError("API вернул результат в новом формате (response.json() должен дать list)")
        return raw
    except (requests.RequestException, ValueError) as error:
        logger.exception(f'ошибка при загрузке данных из API: {error}')
        raise error


def demo_posts(raw, run_id, demo="demo"):
    test_data = ['stupapupa', 'arbuz arbuz', '67', 'chipichipi', 'chapachapa', 'praded navvaro', 'burmalda', 'never gonna give you up', 'uiauiaauiiu', 'fortine balls']
    rng = random.Random(run_id)
    new_data = {
        post_id: {
            "id": post_id,
            "userId": 1,
            "title": " ".join(rng.choices(test_data, k=2)),
            "body": "тестовые данные"
        }
        for post_id in rng.sample(range(1, 201), 50)
    }
    test_post = next(iter(new_data.values()))
    posts = [new_data.pop(post["id"], post) for post in raw] + list(new_data.values())
    if demo == "duplicate_id":
        posts.append(test_post.copy())
    if demo == "missing_user_id":
        test_post["userId"] = None
    return posts


def transform_posts(demo, dag_run, ti):
    raw = ti.xcom_pull(task_ids="extract_posts")
    if demo:
        raw = demo_posts(raw, dag_run.run_id, demo)

    df = pd.DataFrame(raw).rename(columns={"id": "post_id", "userId": "user_id"})
    need_cols = ["post_id", "user_id", "title", "body"]
    left_cols = set(need_cols) - set(df.columns)
    if left_cols:
        raise ValueError(f"не хватает колонок: {sorted(left_cols)}")

    df = df[need_cols].astype({"post_id": "Int64", "user_id": "Int64", "title": "string", "body": "string"})
    return df.to_csv(index=False, header=False)


def load_stg(dag_run, ti):
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stg.post_batches (dag_id, run_id, observed_at)
                VALUES (%s, %s, %s)
                ON CONFLICT (dag_id, run_id) DO NOTHING
                RETURNING batch_id
                """,
                (dag_run.dag_id, dag_run.run_id, dag_run.logical_date)
            )
            inserted_batch = cur.fetchone()
            if inserted_batch is None:
                cur.execute(
                    "SELECT batch_id FROM stg.post_batches WHERE dag_id = %s AND run_id = %s",
                    (dag_run.dag_id, dag_run.run_id)
                )
                batch_id = cur.fetchone()[0]
                logger.info("переиспользую сохранённый батч batch_id=%s", batch_id)
            else:
                batch_id = inserted_batch[0]
                csv_data = ti.xcom_pull(task_ids="transform_posts")

                cur.execute(
                    """
                    SELECT batch_id, applied_at, observed_at >= %s AS is_late
                    FROM stg.post_batches
                    WHERE batch_id < %s
                    ORDER BY batch_id DESC
                    LIMIT 1
                    """,
                    (dag_run.logical_date, batch_id)
                )
                previous_batch = cur.fetchone()
                if previous_batch:
                    previous_id, applied_at, is_late = previous_batch
                    if applied_at is None:
                        raise RuntimeError(f"батч {previous_id} не был загружен в одс, надо загрузить сначала его")
                    if is_late:
                        raise AirflowFailException("время нового пакета меньше или равно последнему батчу, отмена загрузки для сохранения порядка версий")

                cur.execute(
                    """
                    CREATE TEMP TABLE incoming_posts (
                        post_id INTEGER,
                        user_id INTEGER,
                        title TEXT,
                        body TEXT
                    ) ON COMMIT DROP
                    """
                )
                with StringIO(csv_data) as s:
                    cur.copy_expert("COPY incoming_posts FROM STDIN WITH (FORMAT CSV)", s)

                cur.execute(
                    """
                    SELECT
                        COUNT(*),
                        COUNT(post_id) - COUNT(DISTINCT post_id) AS duplicate_ids,
                        COUNT(*) FILTER (
                            WHERE post_id IS NULL OR user_id IS NULL
                                OR COALESCE(title, '') !~ '[^[:space:]]'
                                OR COALESCE(body, '') !~ '[^[:space:]]'
                        ) AS missing_fields
                    FROM incoming_posts
                    """
                )
                row_cnt, duplicate, missing = cur.fetchone()
                if duplicate or missing:
                    raise AirflowFailException(
                        f"проверка батча {batch_id} не прошла: дубли post_id={duplicate}, строки с незаполненными полями={missing}"
                    )
                logger.info("проверка батча %s прошла, строк: %s", batch_id, row_cnt)

                cur.execute(
                    """
                    WITH cte_1 AS (
                        SELECT DISTINCT ON (p.post_id)
                            p.post_id, p.user_id, p.title, p.body
                        FROM stg.posts p
                        JOIN incoming_posts i
                            ON p.post_id = i.post_id
                        ORDER BY p.post_id, p.batch_id DESC
                    )
                    INSERT INTO stg.posts (batch_id, post_id, user_id, title, body)
                    SELECT %s, i.post_id, i.user_id, i.title, i.body
                    FROM incoming_posts i
                    LEFT JOIN cte_1 c
                        ON i.post_id = c.post_id
                    WHERE (i.user_id, i.title, i.body)
                        IS DISTINCT FROM (c.user_id, c.title, c.body)
                    """,
                    (batch_id,)
                )

    return batch_id
