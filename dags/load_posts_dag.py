from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.posts import extract_posts, load_stg, transform_posts

dags_conf = [
    ("load_posts_dag", None, "DAG для загрузки данных API -> stg -> dbt -> ods"),
    ("load_posts_demo_dag", "demo", "DAG с тестовыми данными изменения строк для загрузки данных API -> stg -> dbt -> ods"),
    ("load_posts_duplicate_dag", "duplicate_id", "DAG с дублирующимся post_id"),
    ("load_posts_missing_field_dag", "missing_user_id", "DAG с незаполненным user_id")
]

for dag_id, demo, desc in dags_conf:
    with DAG(
        dag_id=dag_id,
        description=desc,
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
        tags=["hw_2"]
    ):
        extract = PythonOperator(
            task_id="extract_posts",
            python_callable=extract_posts,
            show_return_value_in_logs=False
        )
        transform = PythonOperator(
            task_id="transform_posts",
            python_callable=transform_posts,
            op_kwargs={"demo": demo},
            show_return_value_in_logs=False
        )
        stage_posts = PythonOperator(
            task_id="load_stg",
            python_callable=load_stg
        )
        build_ods = BashOperator(
            task_id="build_ods",
            bash_command='cd "$DBT_PROJECT_DIR" && "$DBT_EXECUTABLE" build --select +posts',
            env={
                "POST_BATCH_ID": "{{ ti.xcom_pull(task_ids='load_stg') }}",
                "DBT_TARGET_PATH": "/tmp/hw2-dbt/target",
                "DBT_LOG_PATH": "/tmp/hw2-dbt/logs"
            },
            append_env=True,
            skip_on_exit_code=None
        )
        extract >> transform >> stage_posts >> build_ods
