import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce_events")
INTERVAL_MIN = float(os.getenv("PRODUCER_INTERVAL_MIN", "0.5"))
INTERVAL_MAX = float(os.getenv("PRODUCER_INTERVAL_MAX", "1.0"))


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")


def build_valid_event():
    event_type = random.choice(["view", "cart", "purchase"])
    amount = round(random.uniform(9.99, 299.99), 2) if event_type == "purchase" else None
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1000, 9999),
        "event_type": event_type,
        "amount": amount,
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def build_malformed_event():
    kind = random.choice(["missing_user", "negative_amount", "bad_json"])
    if kind == "bad_json":
        return "{not-valid-json"
    event = build_valid_event()
    if kind == "missing_user":
        del event["user_id"]
    elif kind == "negative_amount":
        event["event_type"] = "purchase"
        event["amount"] = -15.50
    return json.dumps(event)


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    count = 0

    print(f"Producing to {TOPIC} via {BOOTSTRAP_SERVERS}...")
    try:
        while True:
            count += 1
            if random.random() < 0.05:
                payload = build_malformed_event()
                key = f"bad-{count}"
            else:
                payload = json.dumps(build_valid_event())
                key = f"good-{count}"

            producer.produce(
                topic=TOPIC,
                key=key.encode("utf-8"),
                value=payload.encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)

            if count % 10 == 0:
                producer.flush()
                print(f"Sent {count} events")

            time.sleep(random.uniform(INTERVAL_MIN, INTERVAL_MAX))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        print(f"Stopped after {count} events.")


if __name__ == "__main__":
    main()
