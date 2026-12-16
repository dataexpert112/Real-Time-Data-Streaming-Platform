# Real-Time Data Streaming Platform

A production-style local streaming portfolio project for e-commerce events. It combines Apache Kafka, PySpark Structured Streaming, Delta Lake, PostgreSQL, Prometheus, Grafana, and Streamlit.

## Architecture

```mermaid
flowchart LR
  A[Business Event Sources] --> B[Python Kafka Producers]
  B --> C[Kafka Topics]
  C --> D[Spark Structured Streaming]
  D --> E[Validation and Deduplication]
  E --> F[Event-Time Windows]
  F --> G[Delta Lake]
  F --> H[PostgreSQL]
  D --> I[Dead-Letter Topic]
  G --> J[Historical Analytics]
  H --> K[Streamlit Dashboard]
```

## Implemented data flow

- Seven Python producers generate customer, product, cart, order, payment, inventory, and shipment events.
- Events are partitioned by customer, order, product, or cart IDs so a key's events remain ordered.
- Kafka is started in KRaft mode with three application partitions per topic.
- Spark reads Kafka JSON, validates event structure, deduplicates by `event_id`, applies event-time watermarks, and writes append/upsert sinks.
- Valid order, payment, inventory, and shipment rows are stored in PostgreSQL. Delta Lake writes validated order and customer streams.
- Invalid or malformed events are routed to `dead-letter-events` by the reusable consumer.
- PostgreSQL `event_id` primary keys and Spark deduplication prevent duplicate row insertion.

## Kafka topics

| Topic | Key | Purpose |
|---|---|---|
| customer-events | customer_id | Customer interactions |
| product-events | product_id | Catalog activity |
| cart-events | cart_id | Shopping cart actions |
| order-events | order_id | Orders and status |
| payment-events | order_id | Payments |
| inventory-events | product_id | Stock updates |
| shipment-events | order_id | Shipment updates |
| processed-events | event_id | Processed event notifications |
| failed-events | event_id | Recoverable processing failures |
| dead-letter-events | event_id | Permanently/temporarily invalid events |

Partitioning by business key provides stable ordering while retaining parallelism across keys.

## Event semantics

Event time is the business timestamp in `event_timestamp`; processing time is when the platform handles the event. Spark uses event-time tumbling windows and a configurable 10-minute watermark. Late events beyond the watermark are not included in a finalized window. Processing-time semantics are not used for business window calculations.

## Reliability

- Kafka producer uses `acks=all`, retries, and idempotence.
- Spark uses checkpoint locations for offsets and stateful recovery.
- Restarting the same Spark job and checkpoint recovers prior offsets and state.
- PostgreSQL upserts use `event_id` uniqueness.
- Kafka and Spark provide at-least-once delivery through this architecture. Exactly-once end-to-end behavior is not claimed because external databases and replay paths require coordinated transactions.

## Setup

Prerequisites: Docker Desktop, Python 3.11, Java 17.

```powershell
cd "D:\New folder\Real-Time-Data-Streaming-Platform"
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
docker compose up -d
python -m src.utils.cli init-topics
python -m src.utils.cli producer-all
python -m src.utils.cli stream-all
```

In separate terminals:

```powershell
streamlit run src/dashboard/app.py
python -m src.monitoring.health
```

Kafka UI: `http://localhost:8080`  
Grafana: `http://localhost:3000` (admin/admin)  
Prometheus: `http://localhost:9090`

## CLI

```powershell
python -m src.utils.cli infra-up
python -m src.utils.cli infra-down
python -m src.utils.cli init-topics
python -m src.utils.cli producer-all
python -m src.utils.cli producer --event-type order --rate 5
python -m src.utils.cli stream-all
python -m src.utils.cli stream --job orders
python -m src.utils.cli health
python -m src.utils.cli dashboard
python -m src.utils.cli tests
```

## Testing

Unit tests require no infrastructure:

```powershell
python -m pytest -q tests
```

Kafka integration testing requires Docker and a running broker:

```powershell
docker compose up -d kafka postgres
python -m src.utils.cli init-topics
python -m src.utils.cli producer-all
python -m src.utils.cli stream-all
python -m src.monitoring.health
```

Inspect the DLQ from Kafka UI or with the Kafka console consumer.

## Troubleshooting

- If Kafka is unavailable, wait for the broker health check and inspect `docker compose logs kafka`.
- If Spark cannot find Kafka or Delta packages, verify Java 17 and Internet access for Maven package resolution.
- If PostgreSQL connection fails, verify `.env` values and `docker compose logs postgres`.
- If Docker or Python are unavailable, use Docker Desktop and install Python 3.11 plus Java 17 before rerunning setup.
