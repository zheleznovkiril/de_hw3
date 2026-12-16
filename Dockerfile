FROM apache/airflow:2.11.0-python3.11

USER root
RUN python -m venv /opt/dbt-venv
COPY requirements.txt requirements-airflow.txt /tmp/
RUN /opt/dbt-venv/bin/python -m pip install --no-cache-dir -r /tmp/requirements.txt

USER airflow
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt
