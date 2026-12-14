# Olist Data Platform (v3)

![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.13-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-olist__dw-336791)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3%20%2B%20Parquet-E25A1C)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.0%20KRaft-231F20)

An end-to-end **Data Engineering Platform** built on the **Medallion Architecture** (`Bronze → Silver → Gold`) for the Brazilian Olist e-commerce dataset. It combines a transactional PostgreSQL data warehouse, Apache Airflow batch orchestration, containerized PySpark analytics writing to a partitioned Parquet data lake, and an idempotent Apache Kafka (KRaft) streaming ingestion pipeline.

---

## 1. Executive Summary

### What This Project Does
For non-technical stakeholders: raw e-commerce exports (orders, items, customers, products, sellers, payments, and Portuguese-to-English category translations) are messy, untyped CSV files scattered across multiple tables. This platform automatically ingests, cleans, joins, validates, and models that data into analytics-ready warehouse tables, BI views, and a columnar Parquet data lake—while also supporting real-time order event streaming.

### The Problem It Solves
- **Silent load failures & partial state:** Naive scripts can fail halfway through a batch load and leave tables inconsistent.
- **Unstructured, untyped raw files:** Source CSVs contain raw strings, unjoined category names, and differing table granularities.
- **Lack of orchestration & observability:** Manual script runs lack dependency graphs, automated retries, and run-level visibility.
- **No lake or streaming path:** Relational warehouse tables alone do not demonstrate decoupled columnar lake storage or idempotent event ingestion.

### The Outcome
- **Reliable, quality-gated Medallion warehouse** in PostgreSQL (`olist_dw`) with explicit per-step transactions (`schemas → bronze → silver → gold → quality → views`).
- **Scheduled & observable orchestration** via Apache Airflow (`2.10.5`, `LocalExecutor`) with retries and step-level logs.
- **Decoupled PySpark + Parquet data lake** that avoids relational payment fan-out when computing category revenue.
- **At-least-once, idempotent Kafka streaming** into `bronze.stream_orders` with zero duplicate rows on replay.

### Tech Stack at a Glance

| Component | Technology | Role in v3 Platform |
|---|---|---|
| **Data Warehouse** | PostgreSQL (`olist_dw`) | Medallion schemas (`bronze`, `silver`, `gold`), Star Schema, BI views, stream landing table |
| **Batch Runner & SQL** | Python + `psycopg2` + `python-dotenv` + SQL | Step-based CLI (`run_pipeline.py`), client-side `COPY`, SQL transforms, Python quality assertions |
| **Orchestration** | Apache Airflow `2.10.5` (`LocalExecutor`) | Daily `02:00 UTC` DAG (`olist_medallion`), retries, run history, Web UI (`:8181`) |
| **Lakehouse Processing** | PySpark `3.5.3` + Java 17 (Docker) | JDBC read from Silver, item-grain aggregation, partitioned Parquet output |
| **Data Lake Storage** | Apache Parquet (`lake/gold/monthly_revenue/`) | Columnar analytics dataset partitioned by `year=YYYY/month=MM` |
| **Event Streaming** | Apache Kafka `3.9.0` (KRaft, no ZooKeeper) | `olist.orders` topic (3 partitions), `order_id`-keyed producer, idempotent consumer |
| **Infrastructure** | Docker & Docker Compose | Reproducible isolated stacks for Airflow, Spark, and Kafka |

---

## 2. Problem Statement & Design Goals

Working with real-world e-commerce datasets like Olist exposes several engineering challenges:
- Raw CSVs have header quirks (for example, `product_name_lenght` in `olist_products_dataset.csv`), Portuguese category names, and raw string timestamps.
- Orders can have multiple items **and** multiple payment records; joining both directly in a single fact table fans out item prices if aggregated carelessly.
- Running monolithic scripts on a local machine breaks across environments when paths are hard-coded or host runtimes (such as Java for Spark) are missing.

The v3 platform was engineered around six explicit goals:
1. **Reliability:** Every pipeline stage runs inside its own PostgreSQL transaction with automatic rollback on error and Airflow retries on transient failures.
2. **Observability:** Dual console + timestamped file logging (`logs/`) plus Airflow DAG/task run status and logs.
3. **Idempotency:** Batch Silver/Gold rebuilds are repeatable, and Kafka stream ingestion uses `ON CONFLICT (order_id) DO NOTHING` with manual offset commits strictly after database commit.
4. **Separation of Batch & Stream:** Batch CSV ingestion lands in `bronze.raw_*`, while streaming order events land in `bronze.stream_orders` without disrupting batch quality checks.
5. **Scalability & Decoupling:** Containerized PySpark offloads analytical aggregations from PostgreSQL into partitioned Parquet files.
6. **Auditability:** Quality assertions gate downstream views, and every architecture claim is backed by verified local runs.

---

## 3. System Architecture

```text
                           +---------------------------------------+
                           |  Apache Airflow 2.10.5 (LocalExecutor)|
                           |  DAG: olist_medallion (02:00 UTC)     |
                           |  schemas->bronze->silver->gold->      |
                           |  quality->views                       |
                           +-------------------+-------------------+
                                               |
                                               v
+----------------------+   COPY (stdin)   +----+------------------------------------+
| Raw Olist CSVs (7/9) +----------------->+ PostgreSQL (olist_dw)                   |
| data/*.csv           |                  |                                         |
+----------------------+                  |  [bronze]                               |
                                          |    raw_orders, raw_order_items, ...     |
+----------------------+   confluent-     |    stream_orders (PK: order_id) <---+   |
| Kafka KRaft 3.9.0    |   kafka consumer |                                     |   |
| Topic: olist.orders  +--------------------------------------------------------+   |
| (3 partitions,       |  (ON CONFLICT DO NOTHING + manual commit after DB commit)  |
|  keyed by order_id)  |                  |                                         |
+----------------------+                  |  [silver] (typed, cleaned, joined)      |
                                          |    clean_orders, final_products,        |
                                          |    order_details (order-item grain)     |
                                          |       |                       |         |
                                          |       | SQL Star Schema       | JDBC    |
                                          |       v                       v         |
                                          |  [gold]              +----------------+ |
                                          |    fact_orders       | PySpark 3.5.3  | |
                                          |    dim_customers     | (Docker/Java17)| |
                                          |    dim_products      +--------+-------+ |
                                          |    dim_sellers                |         |
                                          |    dim_date                   v         |
                                          |    vw_kpi_summary    Parquet Data Lake  |
                                          |    vw_monthly_revenue lake/gold/        |
                                          |    vw_revenue_by_category               |
                                          +-----------------------------------------+
```

### Medallion Layers (`olist_dw`)
- **Bronze (`bronze` schema):** Raw landing tables (`raw_orders`, `raw_order_items`, `raw_customers`, `raw_products`, `raw_product_category_translation`, `raw_sellers`, `raw_order_payments`) stored as `TEXT` via PostgreSQL `COPY`, plus `bronze.stream_orders` for Kafka events. *(Note: `data/` includes 9 CSVs; reviews and geolocation datasets are present on disk but not yet ingested or modeled.)*
- **Silver (`silver` schema):** Cleaned, typed tables (`clean_orders`, `clean_order_items`, `clean_customers`, `clean_products`, `clean_sellers`, `clean_order_payments`), `final_products` (with English category names and `'unknown'` fallback), and `order_details` (orders joined to order items at order-item grain).
- **Gold (`gold` schema):** Analytics-ready Star Schema (`fact_orders`, `dim_customers`, `dim_products`, `dim_sellers`, `dim_date`) with B-tree indexes and three BI views (`vw_kpi_summary`, `vw_monthly_revenue`, `vw_revenue_by_category`).

### Important Data Modeling Note: `gold.fact_orders` Grain Caveat
In [03_gold_model.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/03_gold_model.sql), `gold.fact_orders` left-joins `silver.clean_orders` to **both** `silver.clean_order_items` and `silver.clean_order_payments` on `order_id`. That produces an **order-item-payment** grain (`118,434` rows vs. `112,650` rows in `silver.order_details`).
- Because multiple payment records per order fan out item rows, summing `payment_value` (or `price` across payment-fanned rows in `fact_orders`) can overcount revenue on multi-payment orders.
- Always use `COUNT(DISTINCT order_id)` for order counts, and compute item-level revenue from `silver.order_details` (as implemented in the Phase 2 PySpark job [monthly_revenue.py](file:///F:/Self%20Project/Olist%20Data%20engineering/spark/monthly_revenue.py)) to guarantee zero payment fan-out.

---

## 4. Why Each Technology Was Chosen (Benefits & Trade-offs)

| Technology | Why It Was Chosen | Trade-offs & Design Notes |
|---|---|---|
| **PostgreSQL** | Transactional integrity (`commit`/`rollback` per step), schema separation (`bronze`/`silver`/`gold`), fast client-side `COPY` ingestion, and SQL expressiveness. | Single-node vertical scaling; best suited for structured warehouse workloads rather than petabyte-scale unstructured storage. |
| **Apache Airflow `2.10.5`** | Industry-standard DAG orchestration with explicit task dependencies, automatic retries, schedule management, and a built-in Web UI. | Uses `LocalExecutor` with a dedicated metadata Postgres container—lightweight for local/single-host runs, though distributed scale would require `CeleryExecutor` or `KubernetesExecutor`. |
| **PySpark `3.5.3` (Docker)** | Reads `silver` tables over JDBC, performs distributed-ready DataFrame aggregations, and outputs columnar Parquet without requiring Java on the Windows host. | Adds container/JVM startup overhead for small datasets, so it complements rather than replaces PostgreSQL SQL transforms for core warehouse tables. |
| **Partitioned Parquet Lake** | Columnar compression and `year=YYYY/month=MM/` directory pruning decouple analytical outputs from PostgreSQL. | File-based lake lacks ACID table management without a table format layer (such as Delta Lake or Iceberg). |
| **Apache Kafka `3.9.0` (KRaft)** | Demonstrates real-time event streaming without ZooKeeper overhead, deterministic `order_id` partitioning, and manual offset commits after DB writes. | Single-node broker (`replication_factor=1`) is designed for local development/demo rather than multi-broker fault tolerance. |
| **Docker & Compose** | Keeps Airflow, Spark (+ Java 17 + JDBC driver), and Kafka cleanly isolated and reproducible across machines, bridging to host Postgres via `host.docker.internal`. | Requires Docker Desktop running and explicit host-gateway networking on Windows. |
| **Python / `psycopg2` / SQL** | Transparent, dependency-light ETL execution (`run_pipeline.py`) with zero framework lock-in. | Full drop-and-recreate in Silver/Gold prioritizes simplicity and determinism over incremental CDC merges. |

### Note on Legacy v2 Components (Deprecated / Inactive)
Earlier v2 experiments included a Django REST + Celery + Redis control plane (`manage.py`, `olist_platform/`, `pipeline_manager/`, root `Dockerfile`, root `docker-compose.yml`) and Windows Task Scheduler automation. **In v3, Apache Airflow replaces that control plane.** Those legacy files remain in the repository untouched for reference, but they are **inactive**: `pipeline_manager/tasks.py` references a removed `core_pipeline/` path, and `run_pipeline.py` no longer writes to `public.pipeline_runs` or `public.pipeline_steps`.

---

## 5. Data Flow & Pipeline Execution

### A. Batch CLI Path (`run_pipeline.py`)
[`run_pipeline.py`](file:///F:/Self%20Project/Olist%20Data%20engineering/run_pipeline.py) executes steps sequentially (`schemas → bronze → silver → gold → quality → views`), each in its own transaction:
1. `schemas` — runs [00_create_schemas.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/00_create_schemas.sql) to ensure `bronze`, `silver`, and `gold` schemas exist.
2. `bronze` — runs DDL in [01_bronze_load.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/01_bronze_load.sql), truncates the 7 core Bronze tables, and streams CSVs from `data/` via `cursor.copy_expert("COPY ... FROM STDIN WITH (FORMAT CSV, HEADER TRUE)")`.
3. `silver` — runs [02_silver_transform.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/02_silver_transform.sql) to rebuild all 8 Silver tables with type casting, null filtering, category translation, and `silver.order_details`.
4. `gold` — runs [03_gold_model.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/03_gold_model.sql) to rebuild the 4 dimensions, `gold.fact_orders`, and B-tree indexes.
5. `quality` — runs [`run_quality_checks`](file:///F:/Self%20Project/Olist%20Data%20engineering/quality_checks.py#L33-L50) in [quality_checks.py](file:///F:/Self%20Project/Olist%20Data%20engineering/quality_checks.py).
6. `views` — runs [06_bi_views.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/06_bi_views.sql) to create/replace the 3 Gold BI views.

### B. Apache Airflow Orchestration Path (`olist_medallion`)
Defined in [olist_medallion_dag.py](file:///F:/Self%20Project/Olist%20Data%20engineering/airflow/dags/olist_medallion_dag.py) and deployed via [docker-compose.airflow.yml](file:///F:/Self%20Project/Olist%20Data%20engineering/docker-compose.airflow.yml):
- **Schedule:** `0 2 * * *` (daily at `02:00 UTC`), `catchup=False`, `max_active_runs=1`.
- **Resilience:** `retries=2`, `retry_delay=1 minute`.
- **Task Chain:** `schemas >> bronze >> silver >> gold >> quality >> views`, each running `cd /app && python run_pipeline.py --step <step>` via `BashOperator`.
- **UI & Metadata:** Dedicated `postgres:16-alpine` metadata container (`olist_airflow_postgres`); Web UI exposed at `http://localhost:8181` (mapped from `8080` to avoid Windows excluded TCP port range `8026–8125`).

### C. PySpark Gold + Partitioned Parquet Path
Implemented in [monthly_revenue.py](file:///F:/Self%20Project/Olist%20Data%20engineering/spark/monthly_revenue.py) and containerized in [docker/spark/Dockerfile](file:///F:/Self%20Project/Olist%20Data%20engineering/docker/spark/Dockerfile) (`olist-spark:3.5.3` with Java 17 JRE + `pyspark==3.5.3` + bundled `postgresql-42.7.4.jar`):
- Reads `silver.order_details` and `silver.final_products` from `olist_dw` via JDBC (`host.docker.internal:5432`).
- Joins on `product_id`, fills missing categories with `'unknown'`, filters null dates/prices, and aggregates `monthly_revenue` (`ROUND(SUM(price), 2)`), `total_orders` (`COUNT(DISTINCT order_id)`), and `total_items` by `(year, month, category)`.
- Writes partitioned Parquet to `lake/gold/monthly_revenue/year=YYYY/month=MM/`.

### D. Kafka KRaft Idempotent Streaming Path
Implemented in [docker-compose.kafka.yml](file:///F:/Self%20Project/Olist%20Data%20engineering/docker-compose.kafka.yml), [07_bronze_stream_orders.sql](file:///F:/Self%20Project/Olist%20Data%20engineering/sql/07_bronze_stream_orders.sql), [producer.py](file:///F:/Self%20Project/Olist%20Data%20engineering/kafka/producer.py), and [consumer.py](file:///F:/Self%20Project/Olist%20Data%20engineering/kafka/consumer.py):
- **Broker:** Single-node `apache/kafka:3.9.0` in KRaft mode (no ZooKeeper), advertising `localhost:9092` (host) and `kafka:29092` (container network).
- **Producer:** Ensures topic `olist.orders` (3 partitions) exists, reads order rows from `data/olist_orders_dataset.csv`, and publishes JSON events keyed by `order_id` with `acks="all"`.
- **Consumer (`olist-bronze-orders-consumer`):** Runs with `enable.auto.commit=False`, ensures `bronze.stream_orders` exists, batch-inserts rows via `INSERT ... ON CONFLICT (order_id) DO NOTHING RETURNING order_id`, commits PostgreSQL, and **only then** calls `consumer.commit(asynchronous=False)`.

---

## 6. Verified Results (Phases 0–3)

All figures below were directly observed in verified local and containerized runs:

| Phase | Component Verified | Observed Output / Evidence |
|---|---|---|
| **Phase 0 (Warehouse Batch)** | `python run_pipeline.py --step all` | `bronze.raw_orders`: `99,441` · `silver.order_details`: `112,650` · `gold.dim_customers`: `99,441` · `gold.dim_products`: `32,951` · `gold.dim_sellers`: `3,095` · `gold.dim_date`: `634` · `gold.fact_orders`: `118,434` · 3 Gold views created · all 5 quality checks passed |
| **Phase 1 (Airflow)** | `olist_medallion` DAG (`2.10.5`) | Automated scheduled run (`scheduled__2026-12-13T02:00:00+00:00`) and manual run (`manual_phase1_20261215`) completed all 6 tasks in `SUCCESS`; UI `/health` healthy on `http://localhost:8181` |
| **Phase 2 (PySpark + Parquet)** | `olist-spark:3.5.3` container | Connected to `olist_dw` via JDBC and wrote **1,274** aggregated rows as partitioned Parquet to `lake/gold/monthly_revenue/year=YYYY/month=MM/` |
| **Phase 3 (Kafka KRaft)** | `olist_kafka_broker` + `kafka-client` | Published `100` `order_id`-keyed events across 3 partitions `{0: 31, 1: 38, 2: 31}`; initial consume: `consumed=100 \| inserted=100 \| duplicates_skipped=0`; replay consume: `consumed=100 \| inserted=0 \| duplicates_skipped=100`; DB check on `bronze.stream_orders`: `(100, 100, 0, 37)` (`COUNT(*) = 100`, `COUNT(DISTINCT order_id) = 100`, offsets `0–37`) |

---

## 7. Repository Structure

```text
olist-data-warehouse-pipeline/
├── config.py                       # Loads .env DB settings and derives data/, sql/, logs/ paths
├── run_pipeline.py                 # Active v3 step-based CLI orchestrator
├── quality_checks.py               # Python data quality assertions on Gold tables
├── requirements.txt                # Core & legacy Python dependencies
├── .gitignore                      # Ignores .venv/, __pycache__/, .env, logs/, data/, lake/
├── .dockerignore
│
├── sql/
│   ├── 00_create_schemas.sql       # bronze, silver, gold schemas (+ legacy metadata tables)
│   ├── 01_bronze_load.sql          # Bronze raw table DDLs (7 tables)
│   ├── 02_silver_transform.sql     # Silver cleaning, type casting, translation, order_details
│   ├── 03_gold_model.sql           # Gold Star Schema (4 dims + fact_orders + indexes)
│   ├── 04_quality_checks.sql       # Ad-hoc inspection SELECT queries (not run by CLI)
│   ├── 05_analytics_queries.sql    # Grain rules & analytics notes (not run by CLI)
│   ├── 06_bi_views.sql             # vw_kpi_summary, vw_monthly_revenue, vw_revenue_by_category
│   └── 07_bronze_stream_orders.sql # Idempotent Bronze stream table DDL (PK: order_id)
│
├── airflow/
│   └── dags/
│       └── olist_medallion_dag.py  # Airflow DAG chaining 6 BashOperator steps
│
├── spark/
│   └── monthly_revenue.py          # PySpark JDBC -> partitioned Parquet job
│
├── kafka/
│   ├── producer.py                 # order_id-keyed Kafka producer (olist.orders)
│   └── consumer.py                 # Manual-commit, idempotent PostgreSQL consumer
│
├── docker/
│   ├── airflow/                    # Airflow 2.10.5 Dockerfile & requirements.txt
│   ├── spark/                      # PySpark 3.5.3 + Java 17 + PG JDBC Dockerfile & requirements
│   └── kafka/                      # Kafka Python client Dockerfile & requirements
│
├── docker-compose.airflow.yml      # Airflow LocalExecutor stack (UI on :8181)
├── docker-compose.kafka.yml        # Single-node Kafka KRaft stack + client-profile runner
│
├── docs/                           # Continuation context, task specs, progress log, roadmap
│   ├── CONTEXT.md
│   ├── CURRENT_TASK.md
│   ├── PROGRESS.md
│   └── ROADMAP.md
│
├── data/                           # Local CSVs (gitignored; 9 Olist files)
├── logs/                           # Pipeline run logs (gitignored)
├── lake/                           # Partitioned Parquet output (gitignored)
│
├── manage.py                       # [Legacy v2 — deprecated/inactive]
├── Dockerfile                      # [Legacy v2 — deprecated/inactive]
├── docker-compose.yml              # [Legacy v2 — deprecated/inactive]
├── olist_platform/                 # [Legacy v2 Django/Celery config — deprecated/inactive]
└── pipeline_manager/               # [Legacy v2 Django/Celery app — deprecated/inactive]
```

---

## 8. Local Development & Runbook

### Prerequisites
- **PostgreSQL** running locally on port `5432` with database `olist_dw` created.
- **Olist CSV files** placed inside `data/`.
- **Python 3.11+** (tested with `.venv` on Python `3.13.13` containing `psycopg2-binary` and `python-dotenv`).
- **Docker Desktop** running (required for Airflow, PySpark, and Kafka).
- **`.env` file** at the repository root (gitignored):
  ```env
  DB_NAME=olist_dw
  DB_USER=postgres
  DB_PASSWORD=your_password
  DB_HOST=host.docker.internal
  DB_PORT=5432
  ```
  *(Containers reach host PostgreSQL via `host.docker.internal`. When running `run_pipeline.py` directly on the host, override `DB_HOST=localhost`.)*

### 1. Run the Batch Pipeline Locally (Host `.venv`)
```powershell
$env:DB_HOST = "localhost"
python run_pipeline.py --step all
# Or run an individual step:
python run_pipeline.py --step silver
```

### 2. Run via Apache Airflow (Docker)
```powershell
# Boot Airflow metadata DB, webserver, and scheduler
docker compose -f docker-compose.airflow.yml up -d --build

# Check service status
docker compose -f docker-compose.airflow.yml ps
```
- **Airflow UI:** `http://localhost:8181` (local credentials: `admin` / `admin`)
- Trigger `olist_medallion` manually from the UI or let it run on its `02:00 UTC` daily schedule.
- **Stop Airflow:**
  ```powershell
  docker compose -f docker-compose.airflow.yml down
  ```

### 3. Run the PySpark Parquet Job (Docker)
```powershell
# Build image (includes Java 17, PySpark 3.5.3, and PostgreSQL JDBC driver)
docker build -f docker/spark/Dockerfile -t olist-spark:3.5.3 .

# Execute against host PostgreSQL and write partitioned Parquet to lake/
docker run --rm --env-file .env -e DB_HOST=host.docker.internal --add-host=host.docker.internal:host-gateway -v "${PWD}/lake:/app/lake" olist-spark:3.5.3
```

### 4. Run the Kafka KRaft Streaming Demo (Docker)
```powershell
# 1. Start single-node Kafka KRaft broker and wait until healthy
docker compose -f docker-compose.kafka.yml up -d --wait

# 2. Build client & publish first 100 order events keyed by order_id
docker compose -f docker-compose.kafka.yml run --rm --build kafka-client python kafka/producer.py --limit 100

# 3. Consume idempotently into bronze.stream_orders and exit after draining
docker compose -f docker-compose.kafka.yml run --rm kafka-client python kafka/consumer.py --idle-exit-seconds 8

# 4. Verify database state
docker compose -f docker-compose.kafka.yml run --rm kafka-client python -c "import psycopg2; from config import Config; c=psycopg2.connect(dbname=Config.DB_NAME,user=Config.DB_USER,password=Config.DB_PASSWORD,host=Config.DB_HOST,port=Config.DB_PORT); cur=c.cursor(); cur.execute('SELECT COUNT(*), COUNT(DISTINCT order_id), MIN(kafka_offset), MAX(kafka_offset) FROM bronze.stream_orders;'); print(cur.fetchone())"

# 5. Stop Kafka when done
docker compose -f docker-compose.kafka.yml down
```

---

## 9. Data Quality & Observability

- **Automated Quality Gate (`quality_checks.py`):** During the `quality` step, [`run_quality_checks`](file:///F:/Self%20Project/Olist%20Data%20engineering/quality_checks.py#L33-L50) asserts expected row counts on `gold.dim_customers` (`99,441`), `gold.dim_products` (`32,951`), `gold.dim_sellers` (`3,095`), `gold.dim_date` (`634`), and non-empty `gold.fact_orders`. Any mismatch raises `ValueError`, fails the Airflow task, and prevents stale BI views from updating.
- **Inspection SQL (`sql/04_quality_checks.sql`):** Available for manual ad-hoc checks on null keys, duplicate orders/items, and `'unknown'` categories.
- **Execution Tracking & Logs:**
  - Every `run_pipeline.py` invocation writes a timestamped log file under `logs/pipeline_YYYYMMDD_HHMMSS.log` and streams to stdout.
  - Airflow captures per-task logs, execution duration, retries, and DAG run states in its UI and metadata PostgreSQL database (`olist_airflow_postgres`), replacing the legacy v2 `public.pipeline_runs` / `public.pipeline_steps` tables.

---

## 10. Known Limitations & Future Roadmap

- **Airflow–Spark integration is optional:** A `DockerOperator` diff for [olist_medallion_dag.py](file:///F:/Self%20Project/Olist%20Data%20engineering/airflow/dags/olist_medallion_dag.py) has been designed (requiring `apache-airflow-providers-docker` and `/var/run/docker.sock` mounting), but is not enabled by default to keep the batch DAG simple.
- **Static quality assertions:** [quality_checks.py](file:///F:/Self%20Project/Olist%20Data%20engineering/quality_checks.py) checks exact static row counts for the baseline Olist snapshot; moving to incremental or streaming-merged Silver/Gold tables will require threshold/range-based assertions instead of exact counts.
- **Unmodeled source datasets:** `olist_order_reviews_dataset.csv` and `olist_geolocation_dataset.csv` are present in `data/` but not yet loaded.
- **Future improvements:**
  - Incremental CDC / merge loading instead of full Silver/Gold table rebuilds
  - **dbt** models and automated schema/freshness tests
  - Unified Silver/Gold merge consuming both batch `bronze.raw_orders` and streaming `bronze.stream_orders`
  - Cloud deployment (e.g., AWS ECS / EKS + S3 Parquet lake + RDS)

---

## 11. Honest CV / Resume Bullet Points

*(Note: Phases 1–3 are implemented, verified, committed, and pushed on `feature/v3-data-platform`; push Phase 4 docs to keep the repository presentation in sync.)*

- **Architected an end-to-end Medallion Data Warehouse (`Bronze → Silver → Gold`) in PostgreSQL and Python** for 99,441 Olist e-commerce orders, using client-side `COPY` ingestion, transactional step isolation, Star Schema modeling (`118,434` fact rows), BI views, and automated data quality gates.
- **Orchestrated batch ETL pipelines with containerized Apache Airflow `2.10.5` (`LocalExecutor`)**, chaining 6 idempotent tasks (`schemas → bronze → silver → gold → quality → views`) with scheduled daily runs, retry policies, and isolated metadata PostgreSQL persistence.
- **Built a containerized PySpark `3.5.3` analytics pipeline (Java 17 + PostgreSQL JDBC)** that resolves multi-payment fact fan-out by aggregating item-level revenue from `silver.order_details` and writing **1,274** monthly category metrics to a `year=YYYY/month=MM` partitioned Parquet data lake.
- **Implemented an idempotent Apache Kafka `3.9.0` (KRaft) streaming ingestion pipeline** using `order_id`-keyed partitioning across 3 partitions, `ON CONFLICT (order_id) DO NOTHING` persistence into PostgreSQL, and manual offset commits strictly after database transaction commits—verified with zero duplicates across 100-message replay tests.
