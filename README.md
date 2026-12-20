# Real-Time E-Commerce Event Ingestion Pipeline

A local, containerized data engineering pipeline that simulates live e-commerce clickstream and order events, ingests them through Apache Kafka (KRaft mode), validates payloads, routes malformed records to a Dead Letter Queue log (`logs/errors.log`), and sinks clean micro-batches to disk in both **CSV** and **Parquet** formats.

---

## Architecture Overview

| Service / Component | Description | Port / Path |
| :--- | :--- | :--- |
| **`kafka`** | Apache Kafka 3.8.1 broker running in KRaft mode (no ZooKeeper required). | `localhost:9092` (host) / `kafka:29092` (Docker network) |
| **`kafka-ui`** | Provectus Labs web dashboard for inspecting brokers, topics, partitions, and messages. | `http://localhost:8080` |
| **`ecommerce-producer`** | Python service generating JSON events every 0.5–1.0s to `ecommerce_events` (with ~5% malformed records). | N/A |
| **`ecommerce-consumer`** | Python service validating records, logging bad payloads to `logs/errors.log`, and flushing valid batches every 50 rows or 30 seconds. | `./output`, `./logs` |

---

## Project Structure

```text
ecommerce_pipeline/
├── consumer.py          # Kafka consumer, validation, DLQ logging, CSV & Parquet writer
├── producer.py          # Synthetic e-commerce event generator (~5% malformed)
├── Dockerfile           # Container image definition for producer & consumer
├── docker-compose.yml   # Full stack orchestration (Kafka, Kafka UI, Producer, Consumer)
├── requirements.txt     # Python dependencies (confluent-kafka, pyarrow)
├── output/              # Timestamped CSV and Parquet batch files (git-ignored except samples)
├── logs/                # Malformed record Dead Letter Queue (errors.log)
└── README.md            # Project documentation
```

---

## Prerequisites

- **Docker** and **Docker Compose** (e.g., Docker Desktop with WSL 2 integration on Windows, or Docker Engine on Linux/macOS).
- **Git** (optional, for version control).

---

## 1. Start the Pipeline

From the project root directory (`~/ecommerce_pipeline`), build and start all four services in detached mode:

```bash
docker compose up -d --build
```

Check that all containers are running:

```bash
docker compose ps
```

You should see `kafka`, `kafka-ui`, `ecommerce-producer`, and `ecommerce-consumer` up and running.

---

## 2. Verify Data Flow

### Check Container Logs
Stream the consumer logs to watch micro-batches flush to disk every 50 records or 30 seconds:

```bash
docker logs -f --tail 20 ecommerce-consumer
```

Press **`Ctrl + C`** to stop following the logs (containers will continue running in the background).

### Inspect Output Files & DLQ Log
Verify that timestamped CSV and Parquet files are being created in `output/` and malformed records are captured in `logs/errors.log`:

```bash
ls -lh output logs
head -n 5 output/events_*.csv
tail -n 5 logs/errors.log
```

### Inspect Kafka UI
Open **`http://localhost:8080`** in your browser:
1. Navigate to **`local-kraft` → `Topics` → `ecommerce_events`**.
2. Click the **`Messages`** tab to view live JSON events arriving in Kafka.

---

## 3. Event Schema & Data Quality

Each valid event published to `ecommerce_events` follows this JSON schema:

| Field | Type | Notes |
| :--- | :--- | :--- |
| `event_id` | String (UUID) | Unique event identifier |
| `user_id` | Integer | Shopper ID (e.g., `1000`–`9999`) |
| `event_type` | String | `"view"`, `"cart"`, or `"purchase"` |
| `amount` | Float / `null` | Positive float for `"purchase"`, `null` otherwise |
| `timestamp` | Timestamp (UTC) | ISO-8601 string in Kafka; stored as `timestamp[us, tz=UTC]` in Parquet |

Approximately **5%** of generated events are intentionally malformed (missing `user_id`, negative `amount`, or invalid JSON syntax). The consumer catches these without crashing and appends them to `logs/errors.log`.

---

## 4. Stop & Tear Down the Pipeline

To pause just the producer and consumer while keeping Kafka and Kafka UI running:

```bash
docker compose stop producer consumer
```

To stop and remove all containers and the Docker network:

```bash
docker compose down
```

---

## Configuration (Environment Variables)

Key settings are configured via environment variables in `docker-compose.yml` (with local fallbacks for running scripts directly in a Python virtual environment):

- `KAFKA_BOOTSTRAP_SERVERS` — Kafka address (`kafka:29092` inside Docker, `localhost:9092` locally)
- `KAFKA_TOPIC` — Topic name (default: `ecommerce_events`)
- `BATCH_SIZE` — Records per micro-batch flush (default: `50`)
- `BATCH_SECONDS` — Max seconds between flushes (default: `30`)
- `OUTPUT_DIR` / `LOG_DIR` — Output and DLQ log directories