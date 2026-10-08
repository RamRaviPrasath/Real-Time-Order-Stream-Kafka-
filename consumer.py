from confluent_kafka import Consumer
import json
from validate import data_validation

TOPIC = 'orders'

consumer = Consumer({
    'bootstrap.servers':'localhost:9092',
    'group.id' : 'hello-group',
    'auto.offset.reset' : 'earliest'
})

consumer.subscribe([TOPIC])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        try:
            data = json.loads(msg.value().decode('utf-8'))
            result, reason = data_validation(data)
            if result:
                print(f"✅ VALID: {data}")
            else:
                print(f"❌ INVALID: {data} and \nREASON: {reason}")
        except json.JSONDecodeError:
            print("Invalid json value")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()