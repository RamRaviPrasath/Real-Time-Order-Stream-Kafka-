from confluent_kafka import Producer
import json
from faker import Faker
import random
import time

# Initialize faker
faker = Faker()

# fake product data
order_id = 1000
order_items = [
    {"product_name": "Mechanical Keyboard", "product_amount": 124.50},
    {"product_name": "Wireless Earbuds", "product_amount": 79.99},
    {"product_name": "Smartphone Case", "product_amount": 15.25},
    {"product_name": "4K Monitor", "product_amount": 349.95},
    {"product_name": "Coffee Maker", "product_amount": 89.90},
    {"product_name": "Air Fryer", "product_amount": 115.00},
    {"product_name": "Running Shoes", "product_amount": 65.45},
    {"product_name": "Leather Belt", "product_amount": 24.99},
    {"product_name": "Sci-Fi Novel", "product_amount": 14.95},
    {"product_name": "Python Programming Guide", "product_amount": 45.00},
    {"product_name": "Ergonomic Desk Chair", "product_amount": 189.99},
    {"product_name": "Portable Power Bank", "product_amount": 34.50},
    {"product_name": "Electric Toothbrush", "product_amount": 59.95},
    {"product_name": "Smart Water Bottle", "product_amount": 29.00},
    {"product_name": "Noise-Cancelling Headphones", "product_amount": 249.99},
    {"product_name": "Fitness Tracker Smartwatch", "product_amount": 129.50},
    {"product_name": "Ceramic Non-Stick Skillet", "product_amount": 42.75},
    {"product_name": "LED Desk Lamp", "product_amount": 24.00},
    {"product_name": "USB-C Hub Adapter", "product_amount": 38.99},
    {"product_name": "Memory Foam Pillow", "product_amount": 49.95}
]

# Initialize producer
TOPIC = 'orders'
producer = Producer({
    'bootstrap.servers':'localhost:9092'
    })

def on_delivery(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Sent to {msg.topic()} [partition {msg.partition()}] offset {msg.offset()}")

try:
    while True:
        selected_product = random.choice(order_items)
        quantity = random.randint(1, 10)
        event = {
            "order_id" : None if random.random() < 0.5 else order_id,
            "customer_id" : f"CUST-10{random.randint(10, 20)}",
            "product" : None if random.random() < 0.5 else selected_product["product_name"],
            "quantity" : -quantity if random.random() < 0.5 else quantity,
            "amount" : -selected_product["product_amount"] if random.random() < 0.5 else selected_product["product_amount"],
            "event_time" : faker.date_time_this_year().date().isoformat()
        }
        
        producer.produce(
            topic=TOPIC, 
            key= str(event["customer_id"]),
            value= json.dumps(event), 
            callback=on_delivery
        )

        producer.poll(0)
        time.sleep(1)
        order_id += 1

except KeyboardInterrupt:
    print("Producer stopped")
finally:
    producer.flush()
    print("Producer successfully closed")
    

