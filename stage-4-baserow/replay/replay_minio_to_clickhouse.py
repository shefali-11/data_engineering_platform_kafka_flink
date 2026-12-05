
import io
import json
import os
import sys
import urllib.request
from datetime import datetime
import base64
import boto3
import pyarrow.parquet as pq


# Configuration
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "customers-lake")

CLICKHOUSE_URL = os.getenv(
    "CLICKHOUSE_URL",
    "http://clickhouse:8123"
)

MINIO_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]

TOPIC = "baserow_customer_events"

if len(sys.argv) != 2:
    print("Usage: python replay_minio_to_clickhouse.py YYYY-MM-DD")
    sys.exit(1)

EVENT_DATE = sys.argv[1]

# Validate date
datetime.strptime(EVENT_DATE, "%Y-%m-%d")

# MinIO connection
s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    region_name="us-east-1"
)


def clickhouse_query(query):

    username = os.getenv("CLICKHOUSE_USER", "default")
    password = os.environ["CLICKHOUSE_PASSWORD"]

    credentials = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")

    request = urllib.request.Request(
        CLICKHOUSE_URL,
        data=query.encode("utf-8"),
        headers={
            "Content-Type": "text/plain",
            "Authorization": f"Basic {credentials}"
        },
        method="POST"
    )

    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read().decode("utf-8")

# Create an idempotent event table.
clickhouse_query("""
CREATE TABLE IF NOT EXISTS medallion.baserow_customer_events
(
    baserow_row_id UInt64,
    customer_name String,
    city String,
    organization_id String,
    event_timestamp DateTime64(3, 'UTC'),
    raw_json String
)
ENGINE = ReplacingMergeTree
ORDER BY (baserow_row_id, event_timestamp)
""")

# Find archived Parquet objects for requested date.
prefix = (
    f"raw/{TOPIC}/event_date={EVENT_DATE}/"
)

response = s3.list_objects_v2(
    Bucket=MINIO_BUCKET,
    Prefix=prefix
)

objects = response.get("Contents", [])

if not objects:
    print("NO ARCHIVED PARQUET FILES FOUND:", prefix)
    sys.exit(0)

total_inserted = 0
total_invalid = 0

for item in objects:

    key = item["Key"]

    if not key.endswith(".parquet"):
        continue

    print("READING ARCHIVE:", key)

    archived = s3.get_object(
        Bucket=MINIO_BUCKET,
        Key=key
    )

    table = pq.read_table(
        io.BytesIO(archived["Body"].read())
    )

    rows = table.to_pylist()
    clickhouse_rows = []

    for archived_row in rows:

        try:
            event = json.loads(archived_row["raw_json"])

            if not all(
                field in event
                for field in (
                    "baserow_row_id",
                    "customer_name",
                    "city",
                    "organization_id",
                    "event_timestamp"
                )
            ):
                raise ValueError("Required field missing")

            clickhouse_rows.append({
                "baserow_row_id": int(event["baserow_row_id"]),
                "customer_name": str(event["customer_name"]),
                "city": str(event["city"]),
                "organization_id": str(event["organization_id"]),
                "event_timestamp": event["event_timestamp"],
                "raw_json": archived_row["raw_json"]
            })

        except Exception as error:
            total_invalid += 1
            print("INVALID ARCHIVED EVENT:", error)

    if clickhouse_rows:

        payload = "".join(
            json.dumps(row) + "\n"
            for row in clickhouse_rows
        )

        clickhouse_query(
            "INSERT INTO medallion.baserow_customer_events "
            "FORMAT JSONEachRow\n" + payload
        )

        total_inserted += len(clickhouse_rows)

        print(
            "REPLAY INSERTED:",
            len(clickhouse_rows),
            "FROM",
            key
        )

print("REPLAY FINISHED")
print("INSERTED:", total_inserted)
print("INVALID:", total_invalid)
print("DATE:", EVENT_DATE)
