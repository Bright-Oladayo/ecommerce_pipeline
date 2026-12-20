import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce_events")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "ecommerce-consumer-group")
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", "output"))
LOG_DIR = Path(os.getenv("LOG_DIR", "logs"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
BATCH_SECONDS = float(os.getenv("BATCH_SECONDS", "30"))

PARQUET_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("user_id", pa.int64()),
        ("event_type", pa.string()),
        ("amount", pa.float64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
    ]
)


def log_dlq(raw_text: str, reason: str):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    entry = {
        "logged_at": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
        "raw_payload": raw_text,
    }
    with (LOG_DIR / "errors.log").open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")


def validate_event(raw_text: str):
    try:
        record = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return None, f"invalid_json: {exc}"

    if not isinstance(record, dict):
        return None, "payload_not_object"

    for field in ("event_id", "user_id", "event_type", "amount", "timestamp"):
        if field not in record:
            return None, f"missing_{field}"

    if not isinstance(record["user_id"], int) or isinstance(record["user_id"], bool):
        return None, "invalid_user_id"

    if record["event_type"] not in ("view", "cart", "purchase"):
        return None, "invalid_event_type"

    amount = record["amount"]
    if record["event_type"] == "purchase":
        if not isinstance(amount, (int, float)) or isinstance(amount, bool) or amount <= 0:
            return None, "invalid_purchase_amount"
    else:
        if amount is not None:
            return None, "non_null_amount_for_non_purchase"

    try:
        ts_str = str(record["timestamp"]).replace("Z", "+00:00")
        parsed_ts = datetime.fromisoformat(ts_str)
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)
        else:
            parsed_ts = parsed_ts.astimezone(timezone.utc)
    except ValueError as exc:
        return None, f"invalid_timestamp: {exc}"

    return {
        "event_id": str(record["event_id"]),
        "user_id": record["user_id"],
        "event_type": record["event_type"],
        "amount": float(amount) if amount is not None else None,
        "timestamp": parsed_ts,
    }, None


def flush_batch(batch: list[dict]):
    if not batch:
        return

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    csv_path = OUTPUT_DIR / f"events_{stamp}.csv"
    parquet_path = OUTPUT_DIR / f"events_{stamp}.parquet"

    table = pa.Table.from_pylist(batch, schema=PARQUET_SCHEMA)
    pa_csv.write_csv(table, csv_path)
    pq.write_table(table, parquet_path)
    print(f"Flushed {len(batch)} records -> {csv_path.name}, {parquet_path.name}")
    batch.clear()


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    batch = []
    last_flush = time.monotonic()

    print(f"Consuming {TOPIC} (batch={BATCH_SIZE}, flush={BATCH_SECONDS}s)...")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"Consumer error: {msg.error()}")
                else:
                    raw_text = msg.value().decode("utf-8", errors="replace")
                    cleaned, err = validate_event(raw_text)
                    if err:
                        log_dlq(raw_text, err)
                    else:
                        batch.append(cleaned)

            elapsed = time.monotonic() - last_flush
            if len(batch) >= BATCH_SIZE or (batch and elapsed >= BATCH_SECONDS):
                flush_batch(batch)
                consumer.commit(asynchronous=False)
                last_flush = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        flush_batch(batch)
        consumer.commit(asynchronous=False)
        consumer.close()


if __name__ == "__main__":
    main()
