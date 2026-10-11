from confluent_kafka import Producer
import json
from faker import Faker
import random
import time

MODE = "test"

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

TEST_MESSAGES = [
    {"order_id": 2001, "customer_id": "CUST-1010", "product": "Wireless Earbuds",   "quantity": 2, "amount": 79.99,  "event_time": "2026-10-09T10:00:01"},
    {"order_id": 2002, "customer_id": "CUST-1011", "product": "Coffee Maker",       "quantity": 1, "amount": 89.90,  "event_time": "2026-10-09T10:00:02"},
    {"order_id": 2003, "customer_id": "CUST-1012", "product": "Running Shoes",      "quantity": 3, "amount": 65.45,  "event_time": "2026-10-09T10:00:03"},
    {"order_id": 2004, "customer_id": "CUST-1010", "product": "Air Fryer",          "quantity": 1, "amount": 115.00, "event_time": "2026-10-09T10:00:04"},
    {"order_id": 2005, "customer_id": "CUST-1013", "product": "Sci-Fi Novel",       "quantity": 5, "amount": 14.95,  "event_time": "2026-10-09T10:00:05"},
    {"order_id": 2006, "customer_id": "CUST-1011", "product": "4K Monitor",         "quantity": 1, "amount": -349.95, "event_time": "2026-10-09T10:00:06"},
    {"customer_id": "CUST-1012", "product": "Leather Belt", "quantity": 2, "amount": 24.99, "event_time": "2026-10-09T10:00:07"},
    {"order_id": 2008, "customer_id": "CUST-1014", "product": "Smartphone Case",    "quantity": 0, "amount": 15.25,  "event_time": "2026-10-09T10:00:08"},
    {"order_id": 2009, "customer_id": "CUST-1010", "product": None,                 "quantity": 4, "amount": 34.50,  "event_time": "2026-10-09T10:00:09"},
]

CORRUPT_MESSAGE = "not json"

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
    if MODE is "test":
        for r in TEST_MESSAGES:
            producer.produce(
                topic= TOPIC,
                key=str(r["customer_id"]),
                value= json.dumps(r),
                callback=on_delivery
            )
            producer.poll(0)
            time.sleep(1)
        else:
            producer.produce(
                            topic= TOPIC,
                            value= json.dumps(CORRUPT_MESSAGE),
                            callback=on_delivery
                        )
            producer.poll(0)
            print("All message send to consumer")
    else:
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
    

