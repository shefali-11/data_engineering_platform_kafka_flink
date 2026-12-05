
from datetime import datetime
import base64
import json
import urllib.request
import urllib.parse

import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator


# PostgreSQL business source
PG_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "business_source",
    "user": "airflow",
    "password": "airflow123",
}

# ClickHouse configuration
CH_URL = "http://clickhouse:8123/"
CH_AUTH = base64.b64encode(
    b"default:clickhouse123"
).decode("utf-8")


def run_clickhouse_sql(sql):
    request = urllib.request.Request(
        CH_URL,
        data=sql.encode("utf-8"),
        headers={
            "Authorization": "Basic " + CH_AUTH,
            "Content-Type": "text/plain",
        },
        method="POST",
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read().decode("utf-8")


def ingest_postgres_to_bronze():
    connection = psycopg2.connect(**PG_CONFIG)

    try:
        cursor = connection.cursor()
        cursor.execute("""
            SELECT customer_id, customer_name, city,
                   organization_id, status, processing_date
            FROM customers
            ORDER BY customer_id
        """)

        rows = cursor.fetchall()
        if not rows:
            raise ValueError("No records found in PostgreSQL source")

        records = [
            {
                "customer_id": row[0],
                "customer_name": row[1],
                "city": row[2],
                "organization_id": row[3],
                "status": row[4],
                "processing_date": row[5].isoformat(),
            }
            for row in rows
        ]

    finally:
        connection.close()

    # Replace this source's Bronze snapshot safely on each run
    run_clickhouse_sql(
        "TRUNCATE TABLE medallion.bronze_postgres_customers"
    )

    query = (
        "INSERT INTO medallion.bronze_postgres_customers "
        "FORMAT JSONEachRow"
    )

    payload = "\n".join(
        json.dumps(record) for record in records
    ).encode("utf-8")

    url = CH_URL + "?" + urllib.parse.urlencode(
        {"query": query}
    )

    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Authorization": "Basic " + CH_AUTH,
            "Content-Type": "application/json",
        },
        method="POST",
    )

    with urllib.request.urlopen(request, timeout=60) as response:
        print("ClickHouse response:", response.read().decode())

    print("PostgreSQL records loaded:", len(records))


def validate_bronze():
    result = run_clickhouse_sql("""
        SELECT
            count(),
            uniqExact(customer_id),
            countIf(customer_name = ''),
            countIf(city = ''),
            countIf(status NOT IN ('Active', 'Inactive'))
        FROM medallion.bronze_postgres_customers
    """)

    values = [int(value) for value in result.strip().split("\t")]

    total, unique_ids, empty_names, empty_cities, invalid_status = values

    print("Total rows:", total)
    print("Unique customer IDs:", unique_ids)
    print("Empty names:", empty_names)
    print("Empty cities:", empty_cities)
    print("Invalid statuses:", invalid_status)

    if total == 0:
        raise ValueError("Bronze table is empty")

    if total != unique_ids:
        raise ValueError("Duplicate customer IDs detected")

    if empty_names or empty_cities or invalid_status:
        raise ValueError("Data quality validation failed")

    print("BRONZE DATA QUALITY: PASSED")


def build_silver():
    run_clickhouse_sql("""
        CREATE TABLE IF NOT EXISTS
        medallion.silver_postgres_customers
        (
            customer_id UInt32,
            customer_name String,
            city String,
            organization_id UInt32,
            status String,
            processing_date Date
        )
        ENGINE = MergeTree
        ORDER BY customer_id
    """)

    run_clickhouse_sql(
        "TRUNCATE TABLE medallion.silver_postgres_customers"
    )

    run_clickhouse_sql("""
        INSERT INTO medallion.silver_postgres_customers
        SELECT
            customer_id,
            trim(customer_name),
            trim(city),
            organization_id,
            status,
            processing_date
        FROM medallion.bronze_postgres_customers
    """)

    print("SILVER transformation completed")


def build_gold():
    run_clickhouse_sql("""
        CREATE TABLE IF NOT EXISTS
        medallion.gold_postgres_city_summary
        (
            city String,
            status String,
            total_customers UInt64
        )
        ENGINE = MergeTree
        ORDER BY (city, status)
    """)

    run_clickhouse_sql(
        "TRUNCATE TABLE medallion.gold_postgres_city_summary"
    )

    run_clickhouse_sql("""
        INSERT INTO medallion.gold_postgres_city_summary
        SELECT
            city,
            status,
            count() AS total_customers
        FROM medallion.silver_postgres_customers
        GROUP BY city, status
    """)

    print("GOLD aggregation completed")


with DAG(
    dag_id="postgres_medallion_pipeline",
    start_date=datetime(2026, 11, 22),
    schedule=None,
    catchup=False,
    tags=["postgres", "medallion", "data-trustworthiness"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_postgres_to_bronze",
        python_callable=ingest_postgres_to_bronze,
    )

    quality = PythonOperator(
        task_id="validate_bronze_data",
        python_callable=validate_bronze,
    )

    silver = PythonOperator(
        task_id="build_silver",
        python_callable=build_silver,
    )

    gold = PythonOperator(
        task_id="build_gold",
        python_callable=build_gold,
    )

    ingest >> quality >> silver >> gold
