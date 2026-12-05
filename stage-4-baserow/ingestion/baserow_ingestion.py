
import os
import json
from datetime import datetime, timezone

import requests

BASEROW_URL = os.getenv(
    "BASEROW_URL", "https://api.baserow.io"
).rstrip("/")
BASEROW_API_TOKEN = os.getenv("BASEROW_API_TOKEN")
BASEROW_TABLE_ID = os.getenv("BASEROW_TABLE_ID")

CLICKHOUSE_URL = os.getenv(
    "CLICKHOUSE_URL", "http://clickhouse:8123"
)
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")


def ch_query(sql, data=None):
    response = requests.post(
        CLICKHOUSE_URL,
        params={"query": sql},
        data=data,
        auth=(CLICKHOUSE_USER, CLICKHOUSE_PASSWORD),
        timeout=60,
    )
    response.raise_for_status()
    return response.text.strip()


def fetch_rows():
    url = (
        f"{BASEROW_URL}/api/database/rows/table/"
        f"{BASEROW_TABLE_ID}/"
    )

    headers = {
        "Authorization": f"Token {BASEROW_API_TOKEN}"
    }

    params = {
        "user_field_names": "true",
        "size": 200
    }

    rows = []

    while url:
        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=30
        )
        response.raise_for_status()

        payload = response.json()
        rows.extend(payload.get("results", []))

        url = payload.get("next")
        params = None

    return rows


def main():
    if not BASEROW_API_TOKEN or not BASEROW_TABLE_ID:
        raise ValueError(
            "Baserow environment variables are missing"
        )

    ch_query("CREATE DATABASE IF NOT EXISTS medallion")

    ch_query("""
        CREATE TABLE IF NOT EXISTS
        medallion.bronze_baserow_customers_v3
        (
            baserow_row_id UInt64,
            customer_name String,
            city String,
            organization_id UInt64,
            processing_date Date,
            status String,
            raw_json String,
            ingested_at DateTime
        )
        ENGINE = MergeTree
        ORDER BY (baserow_row_id, ingested_at)
    """)

    # Fetch existing Baserow IDs from ClickHouse
    existing_result = ch_query("""
        SELECT DISTINCT baserow_row_id
        FROM medallion.bronze_baserow_customers_v3
        FORMAT TabSeparated
    """)

    existing_ids = {
        int(value)
        for value in existing_result.splitlines()
        if value.strip()
    }

    # Fetch latest records from Baserow
    rows = fetch_rows()

    records = []
    skipped = 0

    for row in rows:
        name = str(row.get("customer_name") or "").strip()

        if not name:
            skipped += 1
            continue

        row_id = int(row["id"])

        # Skip records already present in Bronze
        if row_id in existing_ids:
            skipped += 1
            continue

        records.append({
            "baserow_row_id": row_id,
            "customer_name": name,
            "city": str(row.get("city") or ""),
            "organization_id": int(
                float(row.get("organization_id") or 0)
            ),
            "processing_date": str(
                row.get("processing_date")
                or datetime.now(timezone.utc).date()
            )[:10],
            "status": str(row.get("status") or ""),
            "raw_json": json.dumps(
                row, ensure_ascii=False
            ),
            "ingested_at": datetime.now(
                timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S"),
        })

    if not records:
        print("No new customer records to insert.")
        print(f"Skipped existing/blank records: {skipped}")
        return

    data = "\n".join(
        json.dumps(record, ensure_ascii=False)
        for record in records
    )

    ch_query(
        """
        INSERT INTO
        medallion.bronze_baserow_customers_v3
        FORMAT JSONEachRow
        """,
        data.encode("utf-8"),
    )

    print(f"SUCCESS: {len(records)} new records inserted.")
    print(f"Skipped existing/blank records: {skipped}")
    print(
        "Table: medallion.bronze_baserow_customers_v3"
    )


if __name__ == "__main__":
    main()
