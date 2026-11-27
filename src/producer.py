import json
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers" : "localhost:9092"
})

order_event = {
    "order_id" : "O101",
    "customer_id" : "C101",
    "status": "CREATED",
    "amount" : 1500
}

message = json.dumps(order_event)

producer.produce(
    topic = "orders",
    key = order_event["order_id"],
    value = message.encode("utf-8")
)

producer.flush()

print("Order event sent to Kafka")