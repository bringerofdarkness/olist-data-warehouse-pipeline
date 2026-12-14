# Current Task — Phase 1: Apache Airflow DAG

## Goal

Orchestrate the existing step-based pipeline with Apache Airflow in Docker,
without changing the pipeline's transformation behavior.

## Read first

- `docs/CONTEXT.md`
- `docs/ROADMAP.md`
- `run_pipeline.py` and `config.py`

## Exact work

1. Add a minimal Airflow stack using `LocalExecutor` in a new Compose file
   (for example `docker-compose.airflow.yml`):
   - dedicated Airflow metadata PostgreSQL service
   - Airflow scheduler and web UI (service names depend on the pinned
     Airflow major version)
   - mount the project into the Airflow containers (for example at `/app`)
   - allow containers to reach host PostgreSQL `olist_dw` via
     `host.docker.internal:5432`
2. Add a custom Airflow image (for example `docker/airflow/Dockerfile`) with
   the project's runtime dependencies: `psycopg2-binary`, `python-dotenv`.
   Keep Airflow-specific dependencies out of the root `requirements.txt`.
3. Create `airflow/dags/olist_medallion_dag.py`:
   - tasks invoke `python /app/run_pipeline.py --step <step>`
   - chain: `schemas >> bronze >> silver >> gold >> quality >> views`
   - set `retries=2`, `catchup=False`, `max_active_runs=1`
4. Do not modify or remove the legacy Django/Celery services in this task.
5. Verify by starting Docker Desktop, running the stack, and triggering one
   manual DAG run.

## Files to create

- `airflow/dags/olist_medallion_dag.py`
- `docker/airflow/Dockerfile`
- `docker-compose.airflow.yml`
- optionally `docker/airflow/requirements.txt`

## Blocker

- Docker Desktop engine was not running at the last check; start it first.
- Airflow images may need to be pulled (network required).
- Project writes require approval in this agent environment.
- The database lives on the host, not in the existing Compose stack;
  container networking must use `host.docker.internal`.

## Definition of done

- Airflow UI discovers `olist_medallion` DAG.
- One manual DAG run completes with all six tasks in `SUCCESS`.
- Task logs show each `run_pipeline.py --step` executing against `olist_dw`.
- No regression to `python run_pipeline.py --step all`.
- Commit locally (for example `feat(airflow): add medallion DAG and local Airflow stack`) and push.
- Update `docs/PROGRESS.md`.
