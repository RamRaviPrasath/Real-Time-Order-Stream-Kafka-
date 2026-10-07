from confluent_kafka import Producer
import json

TOPIC = 'orders'

producer = Producer({
    'bootstrap.servers':'localhost:9092'
    })

def on_delivery(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Sent to {msg.topic()} [partition {msg.partition()}] offset {msg.offset()}")

event = {"order_id": 101, "amount": 250.5, "status": "created"}

producer.produce(
    topic=TOPIC, 
    value= json.dumps(event).encode('utf-8'), 
    callback=on_delivery)

producer.flush()
