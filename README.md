# Kafka–Databricks Order Processing Pipeline

An end-to-end **data engineering prototype** that generates e-commerce order lifecycle events with Python, publishes them to Apache Kafka, and processes Kafka-exported data in Databricks using **Auto Loader, PySpark, Spark SQL, and Delta Lake**.

The project demonstrates event-driven ingestion, Kafka consumer groups and offsets, a **Bronze–Silver–Gold Medallion architecture**, data-quality validation, deduplication, incremental Delta `MERGE` operations, and customer-level analytics.

> **Architecture note:** Kafka runs locally in Docker, while Databricks Free Edition processes files uploaded to a Unity Catalog Volume. The current bridge between Kafka and Databricks is a Python JSONL exporter **plus a manual file upload**. The Bronze layer uses Structured Streaming/Auto Loader, but this is **not** a direct, continuously connected Kafka-to-Databricks stream.

## Architecture

```text
Python order-event generator
             |
             v
Apache Kafka — orders topic (3 partitions, replication factor 1)
             |
             v
Python Kafka consumer / JSONL batch exporter
             |
             v
Manual upload to Databricks Unity Catalog Volume
             |
             v
Bronze: Auto Loader -> kafka.default.bronze_orders
             |
             v
Silver: validation + event-ID deduplication + Delta MERGE
        kafka.default.silver_order_events
             |
             v
Gold: latest order state + customer KPIs
        kafka.default.gold_order_summary
        kafka.default.gold_customer_kpis
```

## Tech stack

| Component | Technology |
|---|---|
| Event streaming | Apache Kafka (single-node Docker broker) |
| Producer and consumer | Python, `confluent-kafka` |
| Data exchange | JSONL files |
| Processing | Databricks Free Edition, PySpark, Spark SQL |
| Incremental file ingestion | Databricks Auto Loader / Structured Streaming |
| Storage and tables | Unity Catalog Volumes, Delta Lake |
| Incremental transformations | Delta `MERGE INTO` |
| Version control | Git, GitHub, Databricks Git folders |

## Data model

Each order progresses through four simulated statuses:

`CREATED → APPROVED → SHIPPED → DELIVERED`

An event carries `event_id`, `order_id`, `customer_id`, `status`, `amount`, and `event_timestamp`. The Kafka message uses `order_id` as its key to keep events for a given order on the same partition under the current partitioning setup. Exports preserve Kafka `topic`, `partition`, `offset`, and message `key` alongside the event payload.

The initial load generated **10,000 orders / 40,000 events**. Two subsequent batches added **100 orders / 400 events** and **10 orders / 40 events**, respectively. These are functional-test volumes, not large-scale throughput benchmarks. Earlier manual test records may also exist in Bronze.

## Medallion layers

| Layer | Table | Grain and purpose |
|---|---|---|
| Bronze | `kafka.default.bronze_orders` | Kafka records and metadata, ingested from JSONL by Auto Loader |
| Silver | `kafka.default.silver_order_events` | Valid, deduplicated events; one row per `event_id` |
| Gold | `kafka.default.gold_order_summary` | Latest known status and amount; one row per `order_id` |
| Gold | `kafka.default.gold_customer_kpis` | Orders, delivered orders, delivered-order value, and delivery rate per customer |

The Silver logic validates required fields, allowed statuses, timestamps, and nonnegative amounts, then deduplicates by `event_id`. It does **not** deduplicate by `order_id`, because status transitions are legitimate separate events. The Gold order summary uses window ordering to select the most recent event, and the customer table aggregates from order-level Gold data.

## Repository layout

```text
kafka-databricks-order-pipeline/
├── src/
│   ├── producer.py
│   ├── consumer.py
│   ├── order_event_generator.py
│   └── kafka_to_json.py
├── databricks/
│   ├── 01_kafka_bronze_ingestion
│   ├── 02_kafka_silver_transformations
│   └── 03_kafka_gold_transformations
├── .gitignore
└── README.md
```

*Notebook filenames/extensions may differ slightly according to the Databricks Git export format.*

## Run the prototype

### 1. Start local Kafka

The development environment uses the official `apache/kafka:4.4.0` image with Kafka available at `localhost:9092`.

For an existing container:

```bash
docker start kafka-broker
```

For a new environment, create a broker and topic:

```bash
docker run -d --name kafka-broker -p 127.0.0.1:9092:9092 apache/kafka:4.4.0

docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1
```

### 2. Set up Python

From the repository root, create an environment and install the Kafka client:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install confluent-kafka
```

### 3. Generate and export order events

```bash
python src/order_event_generator.py
python src/kafka_to_json.py
```

The generator's batch size and order-ID prefix are currently configured in the script. The exporter writes newline-delimited JSON files under a local `data/` directory, which is excluded from Git.

> The current exporter is intended for controlled demonstrations. It uses a replayable consumer group with auto-commit disabled, writes batches of 5,000 records, and stops after a period of inactivity. It does **not** yet implement durable offset commits or atomic sink publication. Re-running it can replay records and overwrite identically named files.

### 4. Load files into Databricks

1. In Databricks, use the Unity Catalog Volume `/Volumes/kafka/default/kafka_landing/`.
2. Upload the generated JSONL files to the volume. Give each new batch a **unique filename**; do not overwrite previously processed source files.
3. Run `01_kafka_bronze_ingestion` using the existing Auto Loader checkpoint at `/Volumes/kafka/default/kafka_pipeline_metadata/bronze_orders_checkpoint`.
4. Run the Silver notebook's Delta `MERGE` and then the Gold order and customer KPI transformations.
5. Execute the validation queries in the notebooks to verify counts and data quality.

The notebooks include initial table-creation sections for demonstration. **Do not rerun their `.mode("overwrite")` cells during incremental processing**, as doing so can replace existing tables.

## Incremental processing and recovery lessons

- Auto Loader uses a checkpoint to discover and process newly uploaded files without re-ingesting previously processed filenames.
- Silver uses an insert-only `MERGE` keyed by `event_id`; rerunning it does not insert already-present event IDs.
- Gold uses `MERGE` to maintain latest order state and customer aggregations.
- The project recovered from a real schema mismatch: Kafka JSON used `event_timestamp`, while an early Bronze schema expected `timestamp`. Historical timestamps were restored from the source JSONL files, then Silver and Gold were reconciled.
- Delta Change Data Feed has been enabled on Silver for **future** incremental-change experiments; a version-tracked CDF consumer is not yet implemented.

## Current limitations

- Kafka-to-Databricks file upload is manual rather than a direct continuous Kafka source.
- The exporter does not yet safely coordinate durable output and committed Kafka offsets.
- The existing Silver `MERGE` still scans Bronze rather than consuming only new source changes.
- Some Gold demonstrations still require a full source scan or reconciliation rather than persisted change-version tracking.
- The simulated order lifecycle has minimal time gaps and does not yet model cancellations, late arrivals, or complex event-ordering cases.
- This single-broker, replication-factor-1 Kafka setup is **not highly available**.

## Planned enhancements

- Larger datasets and producer/consumer throughput experiments
- Incremental source tracking with Delta Change Data Feed and persisted processing progress
- Stronger replay, deduplication, and failure-recovery tests
- More realistic event-time and data-quality cases
- SCD Type 2 order-status history using Delta Lake
- Apache Airflow orchestration, subject to Databricks Free Edition integration capabilities

## Project status

**Working prototype:** Kafka event production and consumption, JSONL export, Databricks Bronze ingestion, Silver transformations, Gold summaries, and incremental `MERGE` experiments have been implemented and tested.

**Not yet implemented:** Fully automated, end-to-end continuous Kafka-to-Databricks ingestion and production-grade recovery guarantees.

