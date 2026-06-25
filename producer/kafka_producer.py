import json
import random
import time
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "order_events"

CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty"]
EVENT_TYPES = ["order_placed", "payment_processed", "shipped", "delivered"]
REGIONS = ["North", "South", "East", "West", "Central"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
    acks="all",
    retries=3,
)


def generate_normal_event():
    order_id = str(uuid.uuid4())
    event_time = datetime.utcnow().isoformat()
    return {
        "order_id": order_id,
        "event_type": random.choice(EVENT_TYPES),
        "category": random.choice(CATEGORIES),
        "region": random.choice(REGIONS),
        "amount": round(random.uniform(5.0, 1500.0), 2),
        "quantity": random.randint(1, 10),
        "customer_id": f"CUST_{random.randint(1000, 9999)}",
        "event_time": event_time,
    }


def generate_malformed_event():
    malformed_variants = [
        {"order_id": None, "event_type": "order_placed", "amount": "not_a_number"},
        {"order_id": str(uuid.uuid4()), "amount": -999},
        "this is not a dict at all",
        {},
    ]
    return random.choice(malformed_variants)


def generate_duplicate_event(base_event):
    return base_event.copy()


def generate_late_arrival_event():
    late_time = (datetime.utcnow() - timedelta(minutes=random.randint(6, 30))).isoformat()
    event = generate_normal_event()
    event["event_time"] = late_time
    return event


def send_event(event, key=None):
    message_key = key or str(uuid.uuid4())
    producer.send(TOPIC_NAME, key=message_key, value=event)


def run_producer(events_per_second=5, duration_seconds=300):
    print(f"[Producer] Starting — topic: {TOPIC_NAME} | rate: {events_per_second} evt/s | duration: {duration_seconds}s")
    end_time = time.time() + duration_seconds
    total_sent = 0
    duplicate_pool = []

    while time.time() < end_time:
        batch_start = time.time()

        for _ in range(events_per_second):
            roll = random.random()

            if roll < 0.70:
                event = generate_normal_event()
                send_event(event, key=event["order_id"])
                duplicate_pool.append(event)
                if len(duplicate_pool) > 50:
                    duplicate_pool.pop(0)

            elif roll < 0.80 and duplicate_pool:
                dup = generate_duplicate_event(random.choice(duplicate_pool))
                send_event(dup, key=dup["order_id"])

            elif roll < 0.90:
                event = generate_late_arrival_event()
                send_event(event, key=event["order_id"])

            else:
                malformed = generate_malformed_event()
                send_event(malformed)

            total_sent += 1

        producer.flush()

        elapsed = time.time() - batch_start
        sleep_time = max(0, 1.0 - elapsed)
        time.sleep(sleep_time)

        print(f"[Producer] Total sent: {total_sent} | Time remaining: {int(end_time - time.time())}s")

    producer.close()
    print(f"[Producer] Done. Total messages sent: {total_sent}")


if __name__ == "__main__":
    run_producer(events_per_second=5, duration_seconds=300)
