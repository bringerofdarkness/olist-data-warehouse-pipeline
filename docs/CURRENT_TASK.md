# Current Task — Phase 4: Documentation & README Rewrite

## Goal

Rewrite `README.md` so it accurately reflects the verified v3 Data Platform architecture (`run_pipeline.py` CLI, Apache Airflow DAG, containerized PySpark + partitioned Parquet lake, and Kafka KRaft idempotent streaming demo), removing stale v2 Django/Celery/Windows Task Scheduler/`core_pipeline/` references, and prepare honest CV bullets once all work is committed and pushed.

## Read first

- `docs/CONTEXT.md`
- `docs/PROGRESS.md`
- `docs/ROADMAP.md`
- `README.md`
- `run_pipeline.py`
- `airflow/dags/olist_medallion_dag.py`
- `spark/monthly_revenue.py`
- `kafka/producer.py` & `kafka/consumer.py`

## Exact work

1. **Rewrite `README.md` for v3:**
   - Replace stale v2 references (`core_pipeline/`, Django REST API on `8085`, Celery/Redis as primary orchestration, Windows Task Scheduler, old `public.pipeline_runs` tracking, `psycopg` v3 claims) with the real v3 architecture.
   - Document the end-to-end architecture diagram (`CSV / Kafka KRaft -> PostgreSQL Bronze -> Silver -> Gold + BI Views & PySpark Parquet Lake`, orchestrated by Apache Airflow).
   - Provide an accurate local runbook covering:
     - Local CLI (`python run_pipeline.py --step {all|schemas|bronze|silver|gold|quality|views}`)
     - Apache Airflow Docker stack (`docker-compose.airflow.yml`, UI at `http://localhost:8181`)
     - PySpark Parquet job (`docker/spark/Dockerfile`, `olist-spark:3.5.3`, `lake/gold/monthly_revenue/year=YYYY/month=MM/`)
     - Kafka KRaft streaming demo (`docker-compose.kafka.yml`, `olist.orders`, `bronze.stream_orders`)
   - Note the legacy v2 Django/Celery files as deprecated/retained only for reference (or out of the active v3 path) and document the `gold.fact_orders` grain / item-level revenue design accurately.
2. **Evidence & CV bullets:**
   - Include verified metrics/outputs from Phases 0–3 (no fabricated stats).
   - Draft honest CV bullets covering PostgreSQL Medallion DW, Airflow, PySpark/Parquet, and Kafka KRaft (to be claimed only after all Phase 2–4 commits are pushed).
3. **Final docs sync:**
   - Update `docs/PROGRESS.md`, `docs/CONTEXT.md`, and `docs/ROADMAP.md` once Phase 4 is verified, committed, and pushed.

## Files to create / touch

- `README.md`
- `docs/PROGRESS.md`
- `docs/CONTEXT.md`
- `docs/ROADMAP.md`

## Blocker

- Ensure Phase 2 and Phase 3 changes are committed and pushed on `feature/v3-data-platform` before claiming Spark/Kafka on the CV.
- Project writes and git/GitHub pushes require user approval / manual `git push`.

## Definition of done

- `README.md` accurately matches the actual v3 codebase, commands, ports, and verified outputs with zero stale v2 execution instructions.
- Verified evidence/outputs from Phases 0–3 are documented cleanly.
- Honest CV bullets are ready and gated only on final commit & push.
- `docs/PROGRESS.md`, `docs/CONTEXT.md`, and `docs/ROADMAP.md` mark Phase 4 complete, and all changes are committed and pushed on `feature/v3-data-platform`.
