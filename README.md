# ⚡ Real-Time E-Commerce Analytics Pipeline
### Apache Kafka · PySpark Structured Streaming · Delta Lake · Docker Compose

![Python](https://img.shields.io/badge/Python-3.11-blue?style=flat-square&logo=python)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange?style=flat-square&logo=apachespark)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-7.5-black?style=flat-square&logo=apachekafka)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1-blue?style=flat-square)
![Docker](https://img.shields.io/badge/Docker%20Compose-v3.8-2496ED?style=flat-square&logo=docker)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

---

A fully containerized **streaming data pipeline** that ingests simulated e-commerce events through Apache Kafka, processes them in real time with PySpark Structured Streaming, and persists results to a Delta Lake medallion architecture — all reproducible with a single command.

```bash
git clone https://github.com/tuuser/kafka-spark-streaming
cd kafka-spark-streaming
make up
```

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Services](#services)
- [Pipeline Deep Dive](#pipeline-deep-dive)
  - [Event Producer](#1-event-producer)
  - [Kafka Topic](#2-kafka-topic)
  - [Spark Structured Streaming Consumer](#3-spark-structured-streaming-consumer)
  - [Delta Lake — Medallion Architecture](#4-delta-lake--medallion-architecture)
- [Key Concepts Demonstrated](#key-concepts-demonstrated)
- [Monitoring](#monitoring)
- [Configuration](#configuration)
- [Development](#development)
- [Running Tests](#running-tests)
- [FAQ](#faq)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Docker Network: spark-net               │
│                                                                 │
│  ┌──────────┐    ┌───────────────────┐    ┌──────────────────┐  │
│  │ Producer │───▶│   Apache Kafka    │───▶│  Spark Master    │  │
│  │ (Python) │    │  + Zookeeper      │    │  + Worker(s)     │  │
│  │          │    │  topic: events    │    │                  │  │
│  └──────────┘    └───────────────────┘    └────────┬─────────┘  │
│                                                    │            │
│                           ┌────────────────────────▼──────────┐ │
│                           │         Delta Lake (local)        │ │
│                           │  Bronze ──▶ Silver ──▶ Gold       │ │
│                           │  /data/delta/bronze/events        │ │
│                           │  /data/delta/silver/events        │ │
│                           └───────────────────────────────────┘ │
│                                                                 │
│  ┌──────────────────────┐                                       │
│  │  Jupyter Lab :8888   │  (ad-hoc queries over Delta tables)   │
│  └──────────────────────┘                                       │
└─────────────────────────────────────────────────────────────────┘
```

**Data flow:**

1. The **Python Producer** generates fake e-commerce transactions using `faker` and publishes them to a Kafka topic every 500ms.
2. **Kafka** acts as the fault-tolerant message broker, decoupling ingestion from processing.
3. The **Spark Structured Streaming** job reads from Kafka, applies schema enforcement and window aggregations, then writes to Delta Lake in micro-batches.
4. **Delta Lake** stores data in a Bronze → Silver → Gold medallion pattern with ACID guarantees and full time-travel support.
5. **Jupyter Lab** connects to Spark for interactive exploration of the Delta tables.

---

## Tech Stack

| Layer | Technology | Version | Purpose |
|---|---|---|---|
| Messaging | Apache Kafka | 7.5.0 (Confluent) | Event streaming broker |
| Coordination | Apache Zookeeper | 7.5.0 | Kafka cluster coordination |
| Processing | Apache Spark | 3.5 | Distributed stream processing |
| Language | PySpark | 3.5.0 | Python API for Spark |
| Storage | Delta Lake | 3.1.0 | ACID lakehouse storage |
| Containers | Docker Compose | v3.8 | Service orchestration |
| Exploration | Jupyter Lab | spark-3.5.3 | Interactive analytics |
| Data Gen | Faker | 24.0.0 | Synthetic event generation |

---

## Project Structure

```
kafka-spark-streaming/
│
├── docker-compose.yml          # All 6 services in one file
├── Makefile                    # Convenience commands
├── README.md
│
├── producer/
│   ├── Dockerfile
│   ├── producer.py             # Generates fake e-commerce events
│   └── requirements.txt
│
├── spark/
│   ├── Dockerfile
│   ├── consumer.py             # Reads Kafka → writes Bronze Delta
│   ├── transformations.py      # Bronze → Silver → Gold logic
│   └── spark-defaults.conf     # Spark configuration overrides
│
├── notebooks/
│   └── exploration.ipynb       # Interactive Delta Lake queries
│
├── data/                       # Generated at runtime (gitignored)
    ├── delta/
    │   ├── bronze/
    │   ├── silver/
    │   └── gold/
    └── checkpoints/
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) >= 24.0
- [Docker Compose](https://docs.docker.com/compose/) >= 2.0 (included with Docker Desktop)
- At least **8 GB of RAM** allocated to Docker (Spark + Kafka are memory-hungry)
- `make` (optional but recommended — available on macOS/Linux by default)

**Check your setup:**

```bash
docker --version       # Docker version 24.x.x
docker compose version # Docker Compose version v2.x.x
```

---

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/tuuser/kafka-spark-streaming.git
cd kafka-spark-streaming

# 2. Build images and start all services in detached mode
make up
# or: docker-compose up -d --build

# 3. Wait ~30 seconds for Kafka to be ready, then start the Spark consumer
make stream
# or: docker-compose exec spark-master spark-submit \
#       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 \
#       /app/consumer.py

# 4. In a separate terminal, watch the producer publishing events
make logs
# or: docker compose logs -f producer

# 5. When done, tear everything down (including volumes)
make down
```

Open **Spark UI** at [http://localhost:8080](http://localhost:8080) to watch your streaming job in real time.
Open **Jupyter Lab** at [http://localhost:8888](http://localhost:8888) to query Delta tables interactively.

---

## Services

| Service | Image | Port (host) | Description |
|---|---|---|---|
| `zookeeper` | confluentinc/cp-zookeeper:7.5.0 | — | Kafka cluster coordinator |
| `kafka` | confluentinc/cp-kafka:7.5.0 | 9092 | Message broker |
| `spark-master` | apache/spark:3.5.3 | 8080, 7077 | Spark cluster master + UI |
| `spark-worker` | apache/spark:3.5.3 | — | Spark executor (2 cores, 2GB) |
| `producer` | ./producer (custom) | — | Event generator |
| `jupyter` | quay.io/jupyter/pyspark-notebook:spark-3.5.3 | 8888, 4040 | Interactive notebook |

All services communicate over the internal Docker network `spark-net`, using service names as hostnames (e.g., Spark connects to Kafka via `kafka:29092`).

---

## Pipeline Deep Dive

### 1. Event Producer

`producer/producer.py` generates synthetic e-commerce transactions using the `faker` library and publishes them to the Kafka topic `events` as JSON messages.

**Sample event:**

```json
{
  "event_id":   "a3f1b2c4-...",
  "user_id":    "USR-04821",
  "product_id": "PROD-117",
  "category":   "electronics",
  "amount":     249.99,
  "quantity":   2,
  "country":    "CO",
  "timestamp":  "2024-04-19T14:32:01.123456"
}
```

**Key design decisions:**
- Events are serialized as UTF-8 JSON (Kafka stores raw bytes — Spark deserializes on the consumer side)
- `DELAY_MS` is configurable via environment variable (default: 500ms)
- The producer runs indefinitely in a `while True` loop; Docker's restart policy handles crashes

---

### 2. Kafka Topic

The topic `events` is auto-created by Kafka on first publish (controlled by `KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'`).

**Topic configuration:**
- **Partitions:** 1 (single broker dev setup — increase for production)
- **Replication factor:** 1
- **Retention:** default 7 days

To inspect the topic manually:

```bash
# List all topics
docker-compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list

# Describe topic metadata
docker-compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --describe --topic events

# Consume raw messages (useful for debugging)
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic events \
  --from-beginning \
  --max-messages 10
```

---

### 3. Spark Structured Streaming Consumer

`spark/consumer.py` is the core of the pipeline. It uses the **Structured Streaming** API, which treats the Kafka topic as an unbounded DataFrame that grows over time.

#### Schema enforcement

Kafka delivers all messages as raw bytes. We cast the `value` column to string and parse it with `from_json()` using a strict `StructType` schema:

```python
schema = StructType([
    StructField("event_id",   StringType()),
    StructField("amount",     DoubleType()),
    StructField("timestamp",  StringType()),
    # ... etc
])

events = raw_stream \
    .select(from_json(col("value").cast("string"), schema).alias("data")) \
    .select("data.*")
```

#### Window Aggregations + Watermarking

We compute rolling 1-minute sales totals per category. The `withWatermark()` call tells Spark how long to wait for **late-arriving events** before discarding their time window:

```python
agg_stream = (events
    .withWatermark("event_time", "2 minutes")   # tolerate up to 2min late data
    .groupBy(
        window(col("event_time"), "1 minute"),  # tumbling window
        col("category")
    )
    .agg(
        sum("amount").alias("total_revenue"),
        count("*").alias("num_events"),
        avg("amount").alias("avg_amount")
    )
)
```

#### Output Modes

| Mode | When to use |
|---|---|
| `append` | Only new rows added (requires watermark for aggregations) |
| `complete` | Full result table on every trigger (small result sets) |
| `update` | Only changed rows since last trigger |

This pipeline uses `append` for the Delta Lake sink (event log) and `complete` for the console sink (debug view).

#### Checkpointing

Checkpointing is mandatory for production-grade streaming jobs. It enables **exactly-once processing** by storing the current Kafka offsets and intermediate state to disk:

```python
delta_query = events.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/data/checkpoints/bronze") \
    .start("/data/delta/bronze/events")
```

If the job crashes and restarts, it reads the checkpoint and resumes from exactly where it left off — no duplicate records, no data loss.

---

### 4. Delta Lake — Medallion Architecture

`spark/transformations.py` implements the **Bronze → Silver → Gold** pattern:

```
Bronze  →  Raw, unmodified events from Kafka. Schema enforced, no business logic.
Silver  →  Cleaned, deduplicated, enriched. Ready for analytics.
Gold    →  Pre-aggregated, business-level KPIs. Ready for BI dashboards.
```

#### Bronze → Silver transformation

```python
silver_df = (bronze_df
    .filter(col("amount") > 0)              # remove invalid amounts
    .dropDuplicates(["event_id"])           # idempotent deduplication
    .withColumn("country", upper(col("country")))
    .withColumn("tier",
        when(col("amount") > 200, "premium")
        .when(col("amount") > 50,  "standard")
        .otherwise("low"))
)
```

#### Time Travel

One of Delta Lake's most powerful features — query any previous version of the table:

```python
# Read the state of the table at version 0 (first write)
old_df = spark.read.format("delta") \
    .option("versionAsOf", 0) \
    .load("/data/delta/bronze/events")

# Read the state at a specific timestamp
ts_df = spark.read.format("delta") \
    .option("timestampAsOf", "2024-04-19 14:00:00") \
    .load("/data/delta/bronze/events")

# View full table history
DeltaTable.forPath(spark, "/data/delta/bronze/events").history().show()
```

#### MERGE / Upsert

Delta Lake supports efficient upserts — insert new records, update existing ones atomically:

```python
dt = DeltaTable.forPath(spark, "/data/delta/bronze/events")

(dt.alias("target")
   .merge(new_data.alias("source"), "target.event_id = source.event_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())
```

---

## Key Concepts Demonstrated

This project covers the following Spark and data engineering concepts — particularly relevant for technical interviews and exams:

| Concept | Where in code | Description |
|---|---|---|
| `SparkSession` configuration | `consumer.py` | Setting master, app name, Delta extensions |
| `StructType` / `StructField` | `consumer.py` | Explicit schema definition |
| `readStream` / `writeStream` | `consumer.py` | Structured Streaming API |
| `from_json()` | `consumer.py` | Deserializing JSON in streaming context |
| `withWatermark()` | `consumer.py` | Handling late data in event-time processing |
| `window()` | `consumer.py` | Tumbling window aggregations |
| `outputMode` | `consumer.py` | append vs complete vs update |
| Checkpointing | `consumer.py` | Exactly-once semantics |
| `trigger()` | `consumer.py` | Micro-batch interval control |
| `dropDuplicates()` | `transformations.py` | Idempotent deduplication |
| `when()` / `otherwise()` | `transformations.py` | Conditional column expressions |
| Delta MERGE | `transformations.py` | Atomic upserts |
| Time Travel | `transformations.py` | `versionAsOf`, `timestampAsOf` |
| `DeltaTable.history()` | `transformations.py` | Audit log of all writes |
| Medallion architecture | `transformations.py` | Bronze → Silver → Gold pattern |

---

## Monitoring

### Spark UI

Available at [http://localhost:8080](http://localhost:8080) once the cluster is up.

Key tabs to watch during a streaming job:
- **Jobs** — micro-batch execution timeline
- **Streaming** — input rate, processing rate, batch duration, watermark
- **SQL** — execution plan (use `explain()` in your code to print it)
- **Executors** — memory and CPU usage per worker

### Structured Streaming progress log

Spark prints a JSON progress report to the console after every micro-batch:

```json
{
  "id" : "abc123",
  "batchId" : 42,
  "numInputRows" : 124,
  "inputRowsPerSecond" : 12.4,
  "processedRowsPerSecond" : 248.0,
  "durationMs" : { "getBatch": 8, "commitOffsets": 12, "queryPlanning": 3 }
}
```

### Kafka consumer group lag

Monitor how far behind the Spark consumer is from the latest Kafka offset:

```bash
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --describe \
  --group spark-kafka-stream
```

---

## Configuration

All tunable parameters are exposed as environment variables in `docker-compose.yml`:

| Variable | Service | Default | Description |
|---|---|---|---|
| `DELAY_MS` | producer | `500` | Milliseconds between events |
| `TOPIC` | producer | `events` | Kafka topic name |
| `KAFKA_BOOTSTRAP` | producer | `kafka:29092` | Kafka broker address |
| `SPARK_WORKER_MEMORY` | spark-worker | `2g` | RAM per worker |
| `SPARK_WORKER_CORES` | spark-worker | `2` | CPU cores per worker |

To override, either edit `docker-compose.yml` or pass at runtime:

```bash
DELAY_MS=100 docker-compose up -d producer   # 10 events/second
```

---

## Development

### Adding a new transformation

1. Add your logic to `spark/transformations.py`
2. Restart only the Spark services (no need to rebuild Kafka):

```bash
docker-compose restart spark-master spark-worker
```

### Accessing the Spark shell inside the container

```bash
docker-compose exec spark-master pyspark \
  --master spark://spark-master:7077 \
  --packages io.delta:delta-spark_2.12:3.1.0
```

### Resetting Delta Lake state

```bash
# Remove all Delta data and checkpoints (keeps containers running)
docker-compose exec spark-master rm -rf /data/delta /data/checkpoints
```



## FAQ

**Q: Spark takes forever to start. Is that normal?**

Yes — on first run, `spark-submit` downloads the Kafka and Delta Lake JARs (~200MB). Subsequent runs use the Docker layer cache and are much faster. You can pre-bake the JARs into the Dockerfile to avoid this.

**Q: I see "LeaderNotAvailableException" in Kafka logs.**

Kafka needs 15–20 seconds to elect a partition leader on startup. The producer has a retry loop — this resolves on its own.

**Q: How do I scale to multiple Spark workers?**

```bash
docker-compose up -d --scale spark-worker=3
```

**Q: Can I connect a real BI tool like Metabase or Superset?**

Yes. Run `spark-sql` against the Delta tables and expose it via Thrift Server, or use the `delta-sharing` protocol. See the [Delta Lake docs](https://delta.io/learn/getting-started/) for details.

**Q: What's the difference between `kafka:29092` and `localhost:9092`?**

`kafka:29092` is the **internal** listener (used by services within the Docker network). `localhost:9092` is the **external** listener (used by tools running on your host machine, like a local Kafka client).

---

## License

MIT — see [LICENSE](LICENSE) for details.

---

<p align="center">
  Built to demonstrate real-time data engineering with PySpark · Apache Kafka · Delta Lake
</p>