# Real-Time Order Stream with Kafka

An order pipeline that streams events through **Apache Kafka**, validates them in Python, lands them in **Amazon S3**, and loads and models them in **Snowflake** with **Airflow** and **dbt**.

## Highlights

- **Validation at ingestion:** required fields, data types and positive values
- **Dead-letter queue:** rejected records go to `orders_dlq` with the reason
- **Micro-batching:** S3 uploads at 100 valid records or about 60 seconds
- **Manual offset commits** after the S3 upload, for at-least-once delivery
- **Deduplication** by `order_id` in dbt, with `unique` and `not_null` tests
- **Orchestration** with Airflow and Astronomer Cosmos

## Architecture

```mermaid
flowchart LR
    P[Python producer] --> K[[Kafka: orders]]
    K --> C[Consumer + validation]
    C -->|invalid| D[[Kafka: orders_dlq]]
    C -->|valid, JSON batches| S[(Amazon S3)]
    S -->|COPY INTO| R[(Snowflake RAW)]
    R -->|dbt| M[Staging view and mart tables]
```

Kafka ingestion runs continuously. The warehouse load is a batch job, triggered manually in Airflow.

## Tech Stack

| Layer | Tools |
|---|---|
| Streaming | Apache Kafka 3.9.1 (KRaft, single node) |
| Producer and consumer | Python, confluent-kafka, Faker |
| Data lake | Amazon S3 |
| Warehouse | Snowflake |
| Orchestration | Apache Airflow 3, Astronomer Cosmos |
| Transformation | dbt |
| Containers | Docker Compose |

## Sample Event

```json
{"order_id": 2001, "customer_id": "CUST-1010", "product": "Wireless Earbuds",
 "quantity": 2, "amount": 79.99, "event_time": "2026-10-09T10:00:01"}
```

`amount` is the unit price.

## Data Models

| Model | Type | Description |
|---|---|---|
| `stg_orders` | View | Parses the raw JSON and keeps one row per `order_id` |
| `fct_orders` | Table | Orders with `order_date` and `order_total` |
| `daily_revenue` | Table | Order count and revenue per day |
| `top_products` | Table | Units and revenue per product |

## Getting Started

<details>
<summary>Setup instructions (click to expand)</summary>

### Prerequisites

Python 3, Docker (at least 4 GB RAM), an AWS account with an S3 bucket and a Snowflake account.

### 1. Start Kafka

```bash
docker compose up -d
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders_dlq --bootstrap-server localhost:9092
```

### 2. Install and configure

```bash
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create a `.env` file in the project root:

```env
BUCKET_NAME=your-bucket-name
```

Configure AWS credentials with `aws configure`.

### 3. Run the stream

Use a separate terminal for each command:

```bash
python Consumer/consumer.py
python Consumer/dlq_consumer.py
python Producer/producer.py
```

With `MODE = "test"`, the producer sends 10 messages: 5 valid and 5 invalid. Any other mode generates random orders continuously, many of them deliberately invalid.

### 4. Prepare Snowflake

The DAG expects:

- Database `ORDERS_STREAM` with schemas `RAW` and `CLEAN`
- An external stage `ORDERS_STREAM.RAW.S3_STAGE` pointing to `s3://<bucket>/raw/`
- This raw table:

```sql
CREATE TABLE ORDERS_STREAM.RAW.ORDERS_RAW (
    payload   VARIANT,
    file_name STRING,
    loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

### 5. Run Airflow

```bash
cd airflow
docker compose up airflow-init     # first time only
docker compose up -d
```

Open http://localhost:8080 (local default login: `airflow` / `airflow`), add a Snowflake connection with the ID `snowflake_conn`, then trigger the `orders_stream` DAG. It loads the S3 folder for the run date and runs the dbt models.

</details>

## Project Structure

```
├── Producer/producer.py        # Sends order events
├── Consumer/
│   ├── consumer.py             # Validates, batches, uploads to S3
│   ├── validate.py             # Validation rules
│   └── dlq_consumer.py         # Reads rejected records
├── airflow/
│   ├── dags/load_orders.py     # COPY INTO, then dbt
│   └── dags/dbt/               # dbt project
├── docker-compose.yml          # Kafka
└── requirements.txt
```

## Limitations and Next Steps

- Schedule the DAG instead of triggering it manually.
- Add the Snowflake setup scripts to the repository.
- Use an incremental `fct_orders` model as data grows.
- Add unit tests for the validation rules and CI.
- Run a multi-broker Kafka cluster for fault tolerance.