
import json
from pathlib import Path
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "orders-schema-test-export-v1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["orders"])

output_dir = Path("data/landing_schema_test")
output_dir.mkdir(parents=True, exist_ok=True)

batch_size = 5000
batch_number = 0
total_records = 0
current_batch = []
idle_polls = 0


def save_batch(records, number):
    file_path = output_dir / f"orders_batch_{number:04d}.jsonl"

    with file_path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

    print(f"Saved {len(records)} records to {file_path}")


try:
    while idle_polls < 5:
        message = consumer.poll(1.0)

        if message is None:
            idle_polls += 1
            continue

        if message.error():
            raise RuntimeError(str(message.error()))

        idle_polls = 0

        record = {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "key": (
                message.key().decode("utf-8")
                if message.key() is not None else None
            ),
            "event": json.loads(
                message.value().decode("utf-8")
            )
        }

        if not record["event"].get("order_id", "").startswith("TEST-"):
            continue

        current_batch.append(record)
        total_records += 1

        if len(current_batch) == batch_size:
            batch_number += 1
            save_batch(current_batch, batch_number)
            current_batch = []

    if current_batch:
        batch_number += 1
        save_batch(current_batch, batch_number)

    print(f"\nTotal Kafka records exported: {total_records}")
    print(f"Total files created: {batch_number}")

finally:
    consumer.close()
