from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="mart_dag",
    description="Построение и проверка витрины в dm",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["hw_3"]
):
    build_mart = BashOperator(
        task_id="build_mart",
        bash_command='cd "$DBT_PROJECT_DIR" && "$DBT_EXECUTABLE" build --select posts_by_user',
        skip_on_exit_code=None
    )
