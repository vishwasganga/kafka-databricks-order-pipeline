
import random
from uuid import uuid4
from datetime import datetime, timezone
import json
from confluent_kafka import Producer


def generate_order_events(order_id):
    customer_id = f"C{random.randint(1000, 9999)}"
    amount = round(random.uniform(100, 10000), 2)

    statuses = ["CREATED", "APPROVED", "SHIPPED", "DELIVERED"]
    events = []

    for status in statuses:
        event = {
            "event_id": str(uuid4()),
            "order_id": order_id,
            "customer_id": customer_id,
            "status": status,
            "amount": amount,
            "event_timestamp": datetime.now(timezone.utc).isoformat()
        }

        events.append(event)

    return events

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True
})

total_orders = 10
delivery_count = 0
delivery_errors = 0


def delivery_report(error, message):
    global delivery_count, delivery_errors

    if error is not None:
        delivery_errors += 1
        print(f"Delivery failed: {error}")
    else:
        delivery_count += 1


for i in range(total_orders):
    order_id = f"TEST-{i:05d}"

    events = generate_order_events(order_id)

    for event in events:
        producer.produce(
            topic="orders",
            key=order_id.encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            on_delivery=delivery_report
        )

        producer.poll(0)

    if (i + 1) % 1000 == 0:
        print(f"Generated events for {i + 1} orders")

remaining = producer.flush(30)

print(f"Successful deliveries: {delivery_count}")
print(f"Delivery failures: {delivery_errors}")
print(f"Messages still pending: {remaining}")

