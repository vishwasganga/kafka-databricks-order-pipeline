
import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "orders-replay-group",
    "auto.offset.reset": "earliest"
})

consumer.subscribe(["orders"])

print("Waiting for Kafka messages...")

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            print(f"Kafka error: {message.error()}")
            continue

        order = json.loads(message.value().decode("utf-8"))

        print(
            f"Order: {order['order_id']} | "
            f"Status: {order['status']} | "
            f"Partition: {message.partition()} | "
            f"Offset: {message.offset()}"
        )

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
