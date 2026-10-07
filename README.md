# Real-Time-Order-Stream-Kafka-

## Start
1. Start Kafka: `docker compose up -d`
2. Check it is running: `docker compose ps`
3. Create venv and install: `python -m venv .venv`, activate, `pip install -r requirements.txt`

## Test
1. Terminal 1: `python consumer.py` (keeps running, waiting for messages)
2. Terminal 2: `python producer.py` (sends message)
3. Consumer should print message

## Useful commands
- Create topic manually:
  `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic hello-topic --bootstrap-server localhost:9092`
- List topics:
  `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092`
- Stop: `docker compose down`

## Notes
- Kafka runs on localhost:9092
- Create the topic manually before starting the consumer (safest approach)
- Auto-create may happen when a producer sends to a missing topic, but a consumer will never create a topic
- Stop consumer with Ctrl+C

## Errors I faced
- (Write each error and its solution here)