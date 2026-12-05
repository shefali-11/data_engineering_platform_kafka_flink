
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="baserow_medallion_pipeline",
    description="Baserow to ClickHouse medallion pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["baserow", "clickhouse"],
) as dag:

    check_pipeline = BashOperator(
        task_id="check_pipeline",
        bash_command="echo 'Baserow Medallion pipeline started successfully'",
    )

    check_pipeline
