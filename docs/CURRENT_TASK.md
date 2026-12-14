# Current Task — Phase 2: PySpark Gold + Parquet

## Goal

Add a containerized PySpark job that reads `silver` tables from PostgreSQL (`olist_dw`) via JDBC, computes monthly revenue by product category without payment fan-out, and writes partitioned Parquet (`year=YYYY/month=MM/`) to a gitignored data lake path, then wire it into Airflow.

## Read first

- `docs/CONTEXT.md`
- `docs/ROADMAP.md`
- `config.py`
- `sql/02_silver_transform.sql`
- `sql/06_bi_views.sql`

## Exact work

1. **Turn 1 (PySpark job & container files):**
   - Create `spark/monthly_revenue.py`:
     - Read `silver.order_details` and `silver.final_products` from `olist_dw` via JDBC.
     - Compute monthly revenue by `category` using item-level `price` and `COUNT(DISTINCT order_id)` (avoiding `gold.fact_orders` payment fan-out).
     - Write partitioned Parquet to `lake/gold/monthly_revenue/year=YYYY/month=MM/`.
   - Create `docker/spark/Dockerfile` and `docker/spark/requirements.txt` with Java + PySpark + PostgreSQL JDBC driver (no dependency on host Java).
   - Add `lake/` to `.gitignore`.
2. **Turn 2 (Airflow integration & verification):**
   - Wire the containerized PySpark job into Docker / Airflow (`olist_medallion` DAG or companion task).
   - Build and run the PySpark container against `olist_dw`, verify Parquet partitions and metrics against `silver.order_details`.
3. **Turn 3 (Docs & handoff):**
   - Update `docs/PROGRESS.md`, `docs/CONTEXT.md`, and `docs/ROADMAP.md`, then commit and push on `feature/v3-data-platform`.

## Files touched

- `docs/CURRENT_TASK.md`
- `spark/monthly_revenue.py`
- `docker/spark/Dockerfile`
- `docker/spark/requirements.txt`
- `.gitignore`

## Blocker

- Java is not installed on the Windows host; Spark must run inside Docker.
- Docker commands and file writes outside the agent workspace require approval.
- Pushing to GitHub must be run manually by the user.

## Definition of done

- Containerized PySpark job reads `silver.order_details` and `silver.final_products` via JDBC and writes `lake/gold/monthly_revenue/year=YYYY/month=MM/*.parquet`.
- Aggregated revenue and distinct order counts match item-level `silver.order_details` (no payment fan-out).
- Job runs cleanly via Airflow / Docker without modifying host Java.
- `lake/` is gitignored and not committed.
- Changes are committed and pushed on `feature/v3-data-platform`, and `docs/PROGRESS.md` is updated.
