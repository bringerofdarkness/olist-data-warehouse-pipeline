# v3 Roadmap

Last updated: 2026-12-15 (Asia/Dhaka)

Legend: `[x]` done, `[ ]` pending. Recommended order: Airflow, then PySpark/Parquet, then Kafka.

## Phase 0 — Baseline pipeline reliability — DONE

- [x] Preserve pre-v3 WIP on `wip/pre-v3-refactor` (`fb6ed25`)
- [x] Create `feature/v3-data-platform` from `main` / `v2.0.0` (`7b5dd3a`)
- [x] Add project-root `config.py` with `.env` DB settings
- [x] Move the 7 core CSV loads from SQL `COPY FROM` to Python client-side `copy_expert`
- [x] Make `sql/01_bronze_load.sql` DDL-only; remove hard-coded Windows paths
- [x] Add `psycopg2-binary` and `python-dotenv` to `requirements.txt`
- [x] Replace the runner with an explicit `--step` CLI and per-step transactions
- [x] Verify full pipeline, quality checks, and Gold views
- [x] Commits `99d5adb`, `07c5538`; pushed to `origin/feature/v3-data-platform`

## Phase 1 — Apache Airflow DAG — DONE

- [x] Add a minimal Airflow Docker stack (LocalExecutor) separate from the legacy Celery services
- [x] Create a DAG with chained tasks: schemas → bronze → silver → gold → quality → views
- [x] Each task calls `python /app/run_pipeline.py --step <step>`
- [x] Configure retries, `catchup=False`, `max_active_runs=1`
- [x] Run one DAG execution against local PostgreSQL and verify all tasks succeed
- [x] Commit locally (`a3af145`)
- [x] Push to origin (user action)

## Phase 2 — PySpark Gold + Parquet — DONE

- [x] Add a PySpark job (containerized/local mode) reading Silver via JDBC
- [x] Compute monthly revenue by category (item-level `price`, distinct orders)
- [x] Write partitioned Parquet (`year=YYYY/month=MM`) under a gitignored lake path (`lake/gold/monthly_revenue/`)
- [ ] Optionally write the aggregate back to a PostgreSQL Gold table (deferred/optional)
- [ ] Run via Airflow and verify output (optional DAG diff drafted for review)
- [x] Commit and push (`bf3cc1f`, `1f4ac98`, `96b60ea`)

## Phase 3 — Kafka streaming demo — DONE

- [x] Add single-node Kafka (KRaft) in Docker
- [x] Python producer publishes Olist order events (keyed by `order_id`)
- [x] Consumer writes idempotently to a Bronze stream table
- [x] Commit offsets only after successful DB write
- [x] Verify row counts and duplicate handling
- [x] Commit and push (`62b2ea3`, `f01eb86`)

## Phase 4 — Documentation & README rewrite — DONE (commit/push pending)

- [x] Rewrite `README.md` for v3 (`run_pipeline.py`, Airflow DAG, PySpark/Parquet, Kafka stream) and remove stale v2 Django/Celery/Windows Task Scheduler claims
- [x] Add final architecture diagram and local runbook
- [x] Add Airflow, Spark/Parquet, and Kafka evidence (verified outputs)
- [x] Add honest CV bullets only for committed and verified work
- [ ] Commit and push Phase 4 (user action)

## Explicit rule

Do not list Spark, Kafka, or Airflow as project experience on the CV until the feature is implemented, verified, committed, and pushed.
