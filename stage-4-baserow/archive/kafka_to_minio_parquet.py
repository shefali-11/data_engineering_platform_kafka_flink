
import json
import os
import io
import time
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from kafka import KafkaConsumer, TopicPartition


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = "baserow_customer_events"
KAFKA_GROUP = "baserow-minio-archive"

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "customers-lake")

BATCH_SIZE = 100
POLL_TIMEOUT_MS = 5000


# ----------------------------[----------------------
# MINIO CLIENT
# --------------------------------------------------

s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    region_name="us-east-1"
)

# Confirm bucket exists
s3.head_bucket(Bucket=MINIO_BUCKET)


# --------------------------------------------------
# KAFKA CONSUMER
# --------------------------------------------------

consumer = KafkaConsumer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    api_version=(3, 7, 0),
    group_id=KAFKA_GROUP,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    consumer_timeout_ms=0,
    value_deserializer=lambda value: value.decode("utf-8")
)

consumer.subscribe([KAFKA_TOPIC])

print("MINIO PARQUET ARCHIVER STARTED")
print("Kafka topic:", KAFKA_TOPIC)
print("MinIO bucket:", MINIO_BUCKET)


# --------------------------------------------------
# EVENT DATE EXTRACTION
# --------------------------------------------------

def get_event_date(raw_json):

    try:
        event = json.loads(raw_json)
        timestamp = event.get("event_timestamp")

        if not timestamp:
            return "invalid"

        parsed = datetime.fromisoformat(
            timestamp.replace("Z", "+00:00")
        )

        return parsed.date().isoformat()

    except Exception:
        return "invalid"


# --------------------------------------------------
# PARQUET ARCHIVE
# --------------------------------------------------

def archive_batch(messages):

    grouped = {}

    for message in messages:

        raw_json = message.value
        event_date = get_event_date(raw_json)

        key = (
            event_date,
            message.partition
        )

        grouped.setdefault(key, []).append(message)

    # Upload every group before committing Kafka offsets
    for (event_date, partition), records in grouped.items():

        records.sort(key=lambda item: item.offset)

        rows = []

        for message in records:

            rows.append({
                "raw_json": message.value,
                "event_date": event_date,
                "topic": message.topic,
                "partition": message.partition,
                "offset": message.offset,
                "archived_at": datetime.now(
                    timezone.utc
                ).isoformat()
            })

        table = pa.Table.from_pylist(rows)

        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="snappy")

        first_offset = records[0].offset
        last_offset = records[-1].offset

        object_key = (
            f"raw/{KAFKA_TOPIC}/"
            f"event_date={event_date}/"
            f"partition={partition}/"
            f"offsets-{first_offset}-{last_offset}.parquet"
        )

        s3.put_object(
            Bucket=MINIO_BUCKET,
            Key=object_key,
            Body=buffer.getvalue()
        )

        print(
            "PARQUET ARCHIVED:",
            object_key,
            "| RECORDS:",
            len(records)
        )


# --------------------------------------------------
# CONTINUOUS ARCHIVE LOOP
# --------------------------------------------------

batch = []

try:

    while True:

        polled = consumer.poll(
            timeout_ms=POLL_TIMEOUT_MS,
            max_records=BATCH_SIZE
        )

        for partition_messages in polled.values():
            batch.extend(partition_messages)

        if batch:

            archive_batch(batch)

            # Commit only after all Parquet uploads succeed.
            consumer.commit()

            print(
                "KAFKA OFFSETS COMMITTED:",
                len(batch),
                "MESSAGES"
            )

            batch.clear()

except KeyboardInterrupt:

    print("ARCHIVER STOP REQUESTED")

finally:

    consumer.close()
    print("ARCHIVER STOPPED")
