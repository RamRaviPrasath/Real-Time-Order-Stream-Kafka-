import boto3
import json, time, os
from dotenv import load_dotenv
from datetime import datetime
from validate import data_validation
from confluent_kafka import Consumer, Producer

load_dotenv()

# Initialize topics
TOPIC = "orders"
DLQ_TOPIC = "orders_dlq"
BATCH_SECONDS = 60
BUFFER_MAX = 100
LANDING_DIR = "landing"

os.makedirs(LANDING_DIR, exist_ok=True)

last_batch_time = time.time()
buffer = list()
pending = 0
s3 = boto3.client("s3")
bucket_name = os.getenv("BUCKET_NAME")


# dlq container
def send_to_dlq(payload):
    dlq_producer.produce(
        topic=DLQ_TOPIC, value=json.dumps(payload), callback=on_dlq_delivery
    )
    dlq_producer.poll(0)


# Write file
def write_batch_file(records):
    datetimestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S-%f")
    name = f"orders_{datetimestamp}.json"
    final_path = os.path.join(LANDING_DIR, name)
    temp_path = final_path + ".temp"
    with open(temp_path, "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
    os.replace(temp_path, final_path)


# flush
def flush_batch():
    global buffer, last_batch_time, pending
    if buffer:
        # write_batch_file(buffer)
        load_s3(buffer)
    dlq_producer.flush()
    if pending:
        consumer.commit(asynchronous=False)
    buffer = []
    last_batch_time = time.time()
    pending = 0


def load_s3(records):
    now = datetime.now()
    file_name = f"orders_{now.strftime('%Y-%m-%d_%H-%M-%S-%f')}.json"
    body = "\n".join(json.dumps(r) for r in records) + "\n"

    s3.put_object(
        Bucket=bucket_name,
        Key=f"raw/orders/date={now.strftime('%Y-%m-%d')}/{file_name}",
        Body=body,
        ContentType="application/json",
    )
    print(f"Uploaded {len(records)} records -> {file_name}")


# Initialize consumer
consumer = Consumer(
    {
        "bootstrap.servers": "localhost:9092",
        "group.id": "orders-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
)

consumer.subscribe([TOPIC])

# Initialize dlq producer
dlq_producer = Producer({"bootstrap.servers": "localhost:9092"})


def on_dlq_delivery(err, msg):
    if err:
        print(f"DLQ Delivery failed: {err}")
    else:
        print(
            f"DLQ Sent to {msg.topic()} [partition {msg.partition()}] offset {msg.offset()}"
        )


# Consumer and dlq producer process
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            if pending and (time.time() - last_batch_time) > BATCH_SECONDS:
                flush_batch()
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        pending += 1

        try:
            data = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            send_to_dlq({"data": msg.value().decode("utf-8", errors="replace"), "reason": "Corrupt JSON"})
        else:
            ok, reason = data_validation(data)
            if ok:
                print(f"✅ VALID: {data}")
                buffer.append(data)
            else:
                print(f"\n❌ INVALID: {data} and \nREASON: {reason}")
                payload = {"data": data, "reason": reason}
                send_to_dlq(payload)

        if len(buffer) >= BUFFER_MAX or (
            pending and (time.time() - last_batch_time) > BATCH_SECONDS
        ):
            flush_batch()

except KeyboardInterrupt:
    pass
finally:
    flush_batch()
    consumer.close()
