# Progress Log

## 2026-12-15 — v3 Phase 0 completed

### Completed

- Preserved the unfinished pre-v3 work as commit `fb6ed25` on local branch
  `wip/pre-v3-refactor`.
- Created `feature/v3-data-platform` from `main` / `v2.0.0` (`7b5dd3a`) and
  pushed the branch.
- Added `config.py` for project-root paths and `.env` database settings.
- Moved Bronze loading for 7 core CSVs into Python using client-side
  `copy_expert`; `sql/01_bronze_load.sql` is now DDL-only.
- Added `psycopg2-binary` and `python-dotenv` to `requirements.txt`.
- Replaced `run_pipeline.py` with `--step {all|schemas|bronze|silver|gold|quality|views}`.
- Each step is committed in its own transaction.
- Removed in-run `pipeline_runs` / `pipeline_steps` tracking; Airflow will own it.
- Verified a full local run: Bronze loads, Silver/Gold rebuild, all five quality
  checks pass, and the three Gold BI views are created.
- Commits: `99d5adb` (hard-coded path fix) and `07c5538` (step CLI).
- User pushed both commits to `origin/feature/v3-data-platform`.

### Failed / blocked (exact errors)

- Assistant branch creation was blocked by file permissions:
  - `fatal: cannot lock ref 'refs/heads/wip/pre-v3-refactor': unable to create directory for .git/refs/heads/wip/pre-v3-refactor`
  - `fatal: Unable to create 'F:/Self Project/Olist Data engineering/.git/index.lock': Permission denied`
  - Resolution: user ran the git branch/commit commands manually.
- First local pipeline run from the sandbox could not create its log:
  - `PermissionError: [Errno 13] Permission denied: 'F:\\Self Project\\Olist Data engineering\\logs\\pipeline_20261215_024949.log'`
  - Resolution: reran with approved write access; pipeline succeeded.
- Assistant GitHub access failed:
  - `fatal: unable to access 'https://github.com/bringerofdarkness/olist-data-warehouse-pipeline.git/': schannel: AcquireCredentialsHandle failed: SEC_E_NO_CREDENTIALS (0x8009030e) - No credentials are available in the security package`
  - Resolution: user pushes manually from their terminal.
- Docker Desktop engine was not running at the last check:
  - `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; check if the path is correct and if the daemon is running: open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.`
- Setup process note: staged changes were temporarily carried onto `main`
  before the WIP commit was made; no work was lost and the WIP commit was
  then created on `wip/pre-v3-refactor`.

### Not done yet

- Airflow stack/DAG.
- PySpark/Parquet job.
- Kafka producer/consumer demo.
- README/CV updates.

## 2026-12-15 — Phase 1 Airflow completed

### Completed

- Added `docker-compose.airflow.yml`, `docker/airflow/Dockerfile`,
  `docker/airflow/requirements.txt`, `airflow/dags/olist_medallion_dag.py`,
  and `.dockerignore`.
- Airflow 2.10.5 LocalExecutor stack with a dedicated metadata PostgreSQL
  container; project name changed to `olist_airflow`.
- DAG `olist_medallion` chains six BashOperator tasks:
  `schemas >> bronze >> silver >> gold >> quality >> views`.
- DAG schedule is daily at 02:00 UTC with `catchup=False`,
  `max_active_runs=1`, and `retries=2`.
- Started Docker Desktop, built the image, and verified the scheduler
  container can run `run_pipeline.py --step quality` against host PostgreSQL.
- Airflow UI verified at `http://localhost:8181`; `/health` reported healthy.
- Automated scheduled run `scheduled__2026-12-13T02:00:00+00:00` succeeded.
- Manual run `manual_phase1_20261215` succeeded; all six tasks were SUCCESS.
- Local `python run_pipeline.py --step all` regression check still completed
  successfully.
- Feature commit: `a3af145` (`feat(airflow): add medallion DAG and local Airflow stack`).

### Failed / resolved (exact errors)

- First Airflow webserver start failed to bind host port 8080:
  - `Error response from daemon: ports are not available: exposing port TCP 0.0.0.0:8080 -> 127.0.0.1:0: listen tcp 0.0.0.0:8080: bind: An attempt was made to access a socket in a way forbidden by its access permissions.`
  - Cause: Windows excluded TCP range `8026-8125` includes 8080.
  - Resolution: host mapping changed to `8181:8080`.
- Docker Desktop engine was not running at the start of Phase 1; started it,
  then verified the engine was ready.
- Docker commands from the workspace sandbox hit a named-pipe permission
  restriction (`permission denied while trying to connect to the docker API at
  npipe:////./pipe/dockerDesktopLinuxEngine`); required full-access approval.

### Push status

- Phase 1 commit `a3af145` and docs were pushed by the user to `origin/feature/v3-data-platform`.

## 2026-12-15 — Phase 2 PySpark Gold + Parquet completed

### Completed

- Added `spark/monthly_revenue.py`: reads `silver.order_details` and `silver.final_products` from `olist_dw` via JDBC, computes monthly revenue (`SUM(price)`), `COUNT(DISTINCT order_id)`, and item counts by `category` without `gold.fact_orders` payment fan-out, and writes partitioned Parquet (`year=YYYY/month=MM/`).
- Added `docker/spark/Dockerfile` (`python:3.11-slim-bookworm` + `default-jre-headless` + bundled `postgresql-42.7.4.jar`) and `docker/spark/requirements.txt` (`pyspark==3.5.3`, `python-dotenv>=1.0.0`) so Spark runs without host Java.
- Added `lake/` to `.gitignore`.
- Built Docker image `olist-spark:3.5.3` and ran it against host PostgreSQL `olist_dw` via `host.docker.internal` with `lake/` mounted.
- Verified execution wrote 1,274 aggregated rows as partitioned Parquet under `lake/gold/monthly_revenue/year=YYYY/month=MM/`.
- Drafted optional Airflow DAG integration diff for `airflow/dags/olist_medallion_dag.py` for user review (kept separate from the active 6-task batch DAG for now).

### Push status

- Phase 2 files and doc updates are in the working tree awaiting user commit and `git push` on `feature/v3-data-platform`.

## 2026-12-15 — Phase 3 Kafka streaming demo completed

### Completed

- Added `docker-compose.kafka.yml` (single-node `apache/kafka:3.9.0` KRaft broker + `client`-profile `kafka-client` service), `docker/kafka/Dockerfile`, and `docker/kafka/requirements.txt` (`confluent-kafka==2.6.1`, `psycopg2-binary>=2.9.9`, `python-dotenv>=1.0.0`).
- Added `sql/07_bronze_stream_orders.sql` defining `bronze.stream_orders` (`order_id TEXT PRIMARY KEY` + `kafka_topic`, `kafka_partition`, `kafka_offset`, `event_timestamp`, `ingested_at`).
- Added `kafka/producer.py` (publishes JSON Olist order events from `data/olist_orders_dataset.csv` keyed by `order_id` with `acks="all"`) and `kafka/consumer.py` (`enable.auto.commit=False`, batch upsert via `ON CONFLICT (order_id) DO NOTHING RETURNING order_id`, synchronous offset commit strictly after PostgreSQL `conn.commit()`).
- Verified end-to-end in Docker:
  - Broker (`olist_kafka_broker`, `apache/kafka:3.9.0` KRaft): healthy.
  - Producer: published 100 `order_id`-keyed events to topic `olist.orders` across 3 partitions `{0: 31, 1: 38, 2: 31}`.
  - Consumer initial run: `consumed=100 | inserted=100 | duplicates_skipped=0`.
  - Replay verification: `consumed=100 | inserted=0 | duplicates_skipped=100`.
  - DB check on `bronze.stream_orders`: `(100, 100, 0, 37)` (`COUNT(*) = 100`, `COUNT(DISTINCT order_id) = 100`, offsets `0`–`37`).

### Push status

- Phase 3 files and doc updates are in the working tree awaiting user commit and `git push` on `feature/v3-data-platform`.

## 2026-12-15 — Phase 4 Documentation & README rewrite completed

### Completed

- Rewrote `README.md` for the v3 Data Platform covering:
  - Executive summary, problem statement, design goals, and Tech Stack table.
  - End-to-end architecture diagram (`CSV / Kafka KRaft -> Bronze -> Silver -> Gold + BI Views & PySpark Parquet Lake`, orchestrated by Apache Airflow).
  - Medallion layer breakdown, `gold.fact_orders` order-item-payment grain caveat, and technology trade-offs.
  - Step-by-step runbook for `run_pipeline.py`, Airflow (`:8181`), PySpark (`olist-spark:3.5.3`), and Kafka KRaft (`olist_kafka_broker`).
  - Verified Phase 0–3 metrics/outputs, annotated repository tree marking legacy v2 Django/Celery files as deprecated/inactive, known limitations, and honest CV bullets.
- Synced `docs/PROGRESS.md`, `docs/ROADMAP.md`, and `docs/CONTEXT.md`.

### Push status

- Phases 1–3 are committed and pushed on `origin/feature/v3-data-platform` (latest `f01eb86`).
- Phase 4 changes (`README.md`, `docs/PROGRESS.md`, `docs/CONTEXT.md`, `docs/ROADMAP.md`) are in the working tree awaiting user commit and `git push`.
