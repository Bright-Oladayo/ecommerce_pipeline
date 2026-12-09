import json
import random
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "ecommerce_events"

PRODUCTS = [
    {"product_id": "prd-101", "category": "audio", "price": 129.00},
    {"product_id": "prd-102", "category": "accessories", "price": 24.50},
    {"product_id": "prd-103", "category": "home", "price": 59.99},
    {"product_id": "prd-104", "category": "electronics", "price": 249.00},
]
EVENT_TYPES = ["page_view", "add_to_cart", "order_completed"]


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Sent to {msg.topic()} [partition {msg.partition()}] "
            f"@ offset {msg.offset()}: {msg.key().decode('utf-8')}"
        )


def build_valid_event():
    product = random.choice(PRODUCTS)
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": f"user-{random.randint(1, 25)}",
        "event_type": random.choice(EVENT_TYPES),
        "product_id": product["product_id"],
        "category": product["category"],
        "price": product["price"],
        "quantity": random.randint(1, 3),
        "currency": "USD",
    }


def build_malformed_event():
    # Intentionally bad record: negative quantity or missing price
    choice = random.choice(["bad_qty", "missing_price", "bad_json"])
    if choice == "bad_json":
        return "{not-valid-json"
    event = build_valid_event()
    if choice == "bad_qty":
        event["quantity"] = -2
    elif choice == "missing_price":
        del event["price"]
    return json.dumps(event)


def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    total_events = 40

    for i in range(total_events):
        # ~5% malformed records (2 out of 40)
        if i % 20 == 0:
            payload = build_malformed_event()
            key = f"bad-{i}"
        else:
            payload = json.dumps(build_valid_event())
            key = f"good-{i}"

        producer.produce(
            topic=TOPIC,
            key=key.encode("utf-8"),
            value=payload.encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(0.05)

    producer.flush()
    print("Finished producing events.")


if __name__ == "__main__":
    main()
