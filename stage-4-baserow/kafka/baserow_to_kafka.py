
import os
import json
import requests
import yaml

from pathlib import Path
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import KafkaError



# 1. PROJECT PATHS


PROJECT_DIR = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_DIR / "stage-4-baserow" / ".env"
CONTRACT_FILE = PROJECT_DIR / "stage-4-baserow" / "task-4-data-contract.yaml"



# 2. LOAD ENVIRONMENT VARIABLES


def load_env(path):
    if not path.exists():
        raise FileNotFoundError(f".env file not found: {path}")

    values = {}

    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()

        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")

    return values


# 3. LOAD DATA CONTRACT


def load_contract(path):
    with path.open("r", encoding="utf-8") as file:
        return yaml.safe_load(file)



# 4. FETCH ALL BASEROW RECORDS


def fetch_baserow_records(env):
    base_url = env["BASEROW_URL"].rstrip("/")
    table_id = env["BASEROW_TABLE_ID"]
    token = env["BASEROW_API_TOKEN"]

    url = (
        f"{base_url}/api/database/rows/table/"
        f"{table_id}/?user_field_names=true&size=200"
    )

    headers = {"Authorization": f"Token {token}"}

    records = []

    while url:
        response = requests.get(
            url,
            headers=headers,
            timeout=30
        )

        response.raise_for_status()

        payload = response.json()
        records.extend(payload.get("results", []))
        url = payload.get("next")

    return records



# 5. VALIDATE AND TRANSFORM RECORD


def transform_record(row, contract):

    record = {
        "baserow_row_id": int(row["id"]),
        "customer_name": str(row["customer_name"]).strip(),
        "city": str(row["city"]).strip(),
        "organization_id": str(row["organization_id"]).strip(),
        "processing_date": str(row["processing_date"]),
        "event_timestamp": str(row["event_timestamp"]),
        "status": row.get("status"),
        "raw_json": json.dumps(row, ensure_ascii=False),
        "ingested_at": datetime.now(timezone.utc).isoformat()
    }

    if not record["customer_name"]:
        raise ValueError("customer_name cannot be empty")

    if not record["city"]:
        raise ValueError("city cannot be empty")

    if record["status"] is not None and not isinstance(record["status"], bool):
        raise ValueError("status must be boolean or null")

    datetime.strptime(record["processing_date"], "%Y-%m-%d")

    for field in contract["fields"]:
        name = field["name"]
        value = record.get(name)

        if value is None and not field.get("nullable", False):
            raise ValueError(f"Required field missing: {name}")

    return record



# 6. CREATE KAFKA PRODUCER


def create_producer():

    return KafkaProducer(
        bootstrap_servers=["localhost:9094"],
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=10,
        enable_idempotence=True
    )



# 7. MAIN PIPELINE


def main():

    print("Starting Baserow to Kafka pipeline...")

    env = load_env(ENV_FILE)
    contract = load_contract(CONTRACT_FILE)

    topic = contract["kafka"]["topic"]
    message_key = contract["kafka"]["message_key"]

    print("Kafka topic:", topic)

    records = fetch_baserow_records(env)

    print("Baserow records fetched:", len(records))

    producer = create_producer()

    sent = 0
    failed = 0

    try:
        for row in records:

            try:
                event = transform_record(row, contract)

                key = event[message_key]

                future = producer.send(
                    topic,
                    key=key,
                    value=event
                )

                metadata = future.get(timeout=30)

                sent += 1

                print(
                    f"Published row_id={key}, "
                    f"partition={metadata.partition}, "
                    f"offset={metadata.offset}"
                )

            except Exception as error:
                failed += 1
                print(
                    f"Record failed, row_id={row.get('id')}: {error}"
                )

        producer.flush()

    finally:
        producer.close()

    print("--------------------------------")
    print("PIPELINE COMPLETED")
    print("Records fetched:", len(records))
    print("Events published:", sent)
    print("Records failed:", failed)
    print("--------------------------------")

    if failed:
        raise RuntimeError("Some records failed. Check the errors above.")


if __name__ == "__main__":
    main()
