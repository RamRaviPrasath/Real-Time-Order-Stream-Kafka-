from confluent_kafka import Consumer
import json

DLQ_TOPIC = "orders_dlq"

dlq_consumer = Consumer({
    'bootstrap.servers':'localhost:9092',
    'group.id' : 'dlq_orders_manager',
    'auto.offset.reset' : 'earliest'
})

dlq_consumer.subscribe([DLQ_TOPIC])

try:
    while True:
        msg = dlq_consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        try:
            data = json.loads(msg.value().decode("utf-8"))
            print(f"Received DLQ_Orders: {data}")
        except json.JSONDecodeError:
            print("Invalid json value")
except:
    pass
finally:
    pass
