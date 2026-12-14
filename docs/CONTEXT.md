# Olist Data Warehouse — Continuation Context

Last updated: 2026-12-15 (Asia/Dhaka)

## Repository state

- Local path: `F:\Self Project\Olist Data engineering`
- Remote: `https://github.com/bringerofdarkness/olist-data-warehouse-pipeline`
- Active branch: `feature/v3-data-platform` (origin last verified at `c89e85c`;
  local Phase 1 commit `a3af145` is not pushed yet)
- Base `main`: tag `v2.0.0` at `7b5dd3a`
- Local-only safety branch: `wip/pre-v3-refactor` at `fb6ed25` (old Django/Celery/multi-source experiments; not part of v3)
- Working tree was clean when Phase 1 verification finished.

## Actual entrypoints

- The real pipeline entrypoint is the root `run_pipeline.py`.
- There is **no** `core_pipeline/` directory, despite README references and `pipeline_manager/tasks.py`.
- CLI:
  - `python run_pipeline.py --step all`
  - `python run_pipeline.py --step {schemas|bronze|silver|gold|quality|views}`
- Full-run order: `schemas → bronze → silver → gold → quality → views`.
- `config.py` loads `.env` and derives paths from the project root.
- SQL files:
  - `00_create_schemas.sql`: schemas + `public.pipeline_runs` / `pipeline_steps`
  - `01_bronze_load.sql`: Bronze DDL only (7 tables)
  - `02_silver_transform.sql`: Silver transforms
  - `03_gold_model.sql`: Gold star schema + indexes
  - `04_quality_checks.sql`: inspection SELECTs; not executed by the runner
  - `05_analytics_queries.sql`: comment-only; not executed
  - `06_bi_views.sql`: three Gold views; executed by the `views` step
- `quality_checks.py`: five Python checks with hard-coded expected counts:
  `dim_customers=99441`, `dim_products=32951`, `dim_sellers=3095`,
  `dim_date=634`, `fact_orders` non-empty.

## Data and database state

- `data/` has 9 source CSVs. The current runner loads only the 7 core Olist tables.
- Reviews and geolocation are not modeled or loaded yet.
- Local PostgreSQL database: `olist_dw`.
- Verified row counts after the latest full run:
  - `bronze.raw_orders`: 99,441
  - `silver.order_details`: 112,650
  - `gold.dim_customers`: 99,441
  - `gold.dim_products`: 32,951
  - `gold.dim_sellers`: 3,095
  - `gold.dim_date`: 634
  - `gold.fact_orders`: 118,434
- Gold views exist: `vw_kpi_summary`, `vw_monthly_revenue`, `vw_revenue_by_category`.
- `gold.fact_orders` grain is **order-item-payment**; payment rows fan out items.
  Use `SUM(price)` for item revenue and `COUNT(DISTINCT order_id)` for order KPIs.
  Do not sum `payment_value` carelessly.
- `silver.clean_pharmaceuticals` exists in the database from an older unrelated
  `setup_compliance.py` run; it is not part of the current pipeline.
- The current runner no longer writes `public.pipeline_runs` or
  `public.pipeline_steps`; historical rows remain in the database.

## Legacy Django/Celery stack

- Still present: `manage.py`, `olist_platform/`, `pipeline_manager/`, and the
  root `docker-compose.yml` (Redis + Django backend + Celery worker).
- It is not the active v3 execution path.
- `pipeline_manager/tasks.py` still points to the missing
  `core_pipeline/run_pipeline.py`, so the old API/Celery run path is broken
  or stale.
- Root `docker-compose.yml` has no PostgreSQL service; it expects host
  PostgreSQL via `host.docker.internal`.
- Do not use Django/Celery monitoring as the source of truth for v3.
  Airflow is intended to own orchestration/monitoring.
- Legacy containers from the original Compose stack may also be running in
  Docker; they are not part of the v3 Airflow stack.

## Airflow stack (Phase 1)

- Files: `docker-compose.airflow.yml`, `docker/airflow/Dockerfile`,
  `docker/airflow/requirements.txt`, `airflow/dags/olist_medallion_dag.py`,
  `.dockerignore`.
- Airflow 2.10.5 with `LocalExecutor`; dedicated metadata PostgreSQL container
  (`olist_airflow_postgres`); Compose project name `olist_airflow`.
- DAG `olist_medallion`: daily schedule at `02:00` UTC, `catchup=False`,
  `max_active_runs=1`, `retries=2`. Tasks chain:
  `schemas >> bronze >> silver >> gold >> quality >> views`.
- Each task runs `cd /app && python run_pipeline.py --step <step>`.
- UI: `http://localhost:8181` (local login `admin` / `admin`). Host port 8080
  is inside a Windows excluded port range, so it is mapped to container 8080
  from host port 8181.
- Verified via a scheduled run and manual run `manual_phase1_20261215`:
  all six tasks SUCCESS; UI `/health` healthy. The local
  `python run_pipeline.py --step all` path still works.
- Start/check:
  - `docker compose -f docker-compose.airflow.yml up -d --build`
  - `docker compose -f docker-compose.airflow.yml ps`
- Containers reach host PostgreSQL `olist_dw` via `host.docker.internal`
  (verified).

## Config and environment

- `.env` is gitignored. DB variables: `DB_NAME` (`olist_dw`), `DB_USER`,
  `DB_PASSWORD`, `DB_HOST` (`host.docker.internal`), `DB_PORT` (`5432`).
  It also contains `DATA_DIR=/app/data`, `SQL_DIR=/app/sql`, `LOG_DIR=/app/logs`,
  which `config.py` currently ignores in favor of project-root paths.
- Local verification uses `DB_HOST=localhost` (environment override) because
  `host.docker.internal` is for containers.
- Local `.venv` Python is 3.13.13 and has `psycopg2` + `python-dotenv`;
  Django/Celery are not installed there.
- Docker Desktop is installed and was running for Phase 1 verification.
  In the agent sandbox, Docker named-pipe access requires full-access approval.
  Java is not installed on the host; use containers for Spark.
- The project is outside the agent workspace; file writes require approval.
- The agent cannot authenticate to GitHub; the user pushes manually.

## Constraints

- Keep the existing pipeline working and tested after every change.
- Make small, meaningful commits on `feature/v3-data-platform`.
- Do not commit `data/`, `logs/`, `.env`, or `.venv`.
- Do not claim Spark, Kafka, or Airflow on the CV until implemented, tested,
  committed, and pushed. Airflow is implemented and tested in local commit
  `a3af145`; user push is pending.
- The README currently describes the older architecture and should be updated
  in the final docs phase.
