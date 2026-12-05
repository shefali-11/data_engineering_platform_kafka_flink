import os, requests
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

def query(sql):
    r = requests.post(os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123"), params={"query": sql}, auth=(os.getenv("CLICKHOUSE_USER", "default"), os.getenv("CLICKHOUSE_PASSWORD", "")), timeout=120)
    r.raise_for_status()

def silver():
    query("CREATE TABLE IF NOT EXISTS medallion.silver_baserow_customers_v3 ENGINE=MergeTree ORDER BY baserow_row_id AS SELECT baserow_row_id, argMax(customer_name,ingested_at) customer_name, argMax(city,ingested_at) city, argMax(organization_id,ingested_at) organization_id, max(processing_date) processing_date, argMax(status,ingested_at) status FROM medallion.bronze_baserow_customers_v3 WHERE 0")
    query("TRUNCATE TABLE medallion.silver_baserow_customers_v3")
    query("INSERT INTO medallion.silver_baserow_customers_v3 SELECT baserow_row_id,argMax(customer_name,ingested_at),argMax(city,ingested_at),argMax(organization_id,ingested_at),max(processing_date),multiIf(argMax(status,ingested_at) IN ('True','true','1','Active'),'Active',argMax(status,ingested_at) IN ('False','false','0','Inactive',''),'Inactive',argMax(status,ingested_at)) FROM medallion.bronze_baserow_customers_v3 GROUP BY baserow_row_id")

def gold():
    query("CREATE TABLE IF NOT EXISTS medallion.gold_baserow_city_summary ENGINE=MergeTree ORDER BY city AS SELECT city,count() total_customers,countIf(status='Active') active_customers,countIf(status='Inactive') inactive_customers,max(processing_date) latest_processing_date FROM medallion.silver_baserow_customers_v3 WHERE 0")
    query("TRUNCATE TABLE medallion.gold_baserow_city_summary")
    query("INSERT INTO medallion.gold_baserow_city_summary SELECT city,count(),countIf(status='Active'),countIf(status='Inactive'),max(processing_date) FROM medallion.silver_baserow_customers_v3 GROUP BY city")

with DAG(dag_id="baserow_medallion_pipeline", start_date=datetime(2026,1,1), schedule=None, catchup=False, tags=["stage4","baserow"]) as dag:
    ingest = BashOperator(task_id="ingest_baserow", bash_command="python /opt/airflow/stage4/ingestion/baserow_ingestion.py")
    silver_task = PythonOperator(task_id="build_silver", python_callable=silver)
    gold_task = PythonOperator(task_id="build_gold", python_callable=gold)
    ingest >> silver_task >> gold_task

