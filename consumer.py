import json
from pathlib import Path
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "ecommerce_events"
OUTPUT_DIR = Path("output")


def validate_event(raw_text: str):
    try:
        record = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return None, f"Invalid JSON: {exc}"

    if not isinstance(record, dict):
        return None, "Payload is not a JSON object"

    required_fields = [
        "event_id",
        "timestamp",
        "user_id",
        "event_type",
        "product_id",
        "category",
        "price",
        "quantity",
        "currency",
    ]
    for field in required_fields:
        if field not in record:
            return None, f"Missing field: {field}"

    if not isinstance(record["price"], (int, float)) or record["price"] <= 0:
        return None, f"Invalid price: {record['price']}"

    if not isinstance(record["quantity"], int) or record["quantity"] <= 0:
        return None, f"Invalid quantity: {record['quantity']}"

    return record, None


def save_records(records: list[dict]):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    if not records:
        print("No valid records to save.")
        return

    table = pa.Table.from_pylist(records)
    csv_path = OUTPUT_DIR / "events.csv"
    parquet_path = OUTPUT_DIR / "events.parquet"

    pa_csv.write_csv(table, csv_path)
    pq.write_table(table, parquet_path)
    print(f"Saved {len(records)} valid records to {csv_path} and {parquet_path}")


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "ecommerce-consumer-group",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC])
    valid_records = []
    empty_polls = 0

    print("Listening for events... (stops after idle timeout)")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                empty_polls += 1
                # Stop after 5 seconds of no new messages so a test run finishes cleanly
                if empty_polls >= 5:
                    break
                continue

            empty_polls = 0
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                break

            raw_text = msg.value().decode("utf-8")
            record, err = validate_event(raw_text)
            if err:
                print(f"Skipped malformed record: {err}")
            else:
                valid_records.append(record)
    finally:
        consumer.close()

    save_records(valid_records)


if __name__ == "__main__":
    main()
