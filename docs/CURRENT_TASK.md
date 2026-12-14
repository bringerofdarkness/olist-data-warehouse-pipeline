# Current Task — Phase 3: Kafka Streaming Demo

## Goal

Add a single-node Kafka (KRaft) demo in Docker with a Python producer that publishes Olist order events keyed by `order_id` and an idempotent Python consumer that persists events to a Bronze stream table in `olist_dw`, committing Kafka offsets only after a successful database write.

## Read first

- `docs/CONTEXT.md`
- `docs/ROADMAP.md`
- `docs/PROGRESS.md`
- `config.py`
- `sql/00_create_schemas.sql`
- `sql/01_bronze_load.sql`

## Exact work

1. **Infrastructure (Kafka KRaft in Docker):**
   - Add a standalone `docker-compose.kafka.yml` (single-node Kafka in KRaft mode, no ZooKeeper) and any needed `docker/kafka/` client Dockerfile/requirements, keeping it separate from `docker-compose.airflow.yml` and legacy `docker-compose.yml`.
2. **Bronze stream table:**
   - Add DDL (e.g., `sql/07_bronze_stream_orders.sql` or integrated DDL) for `bronze.stream_orders` with `order_id` primary/unique key and ingestion metadata (`kafka_topic`, `kafka_partition`, `kafka_offset`, `ingested_at`) so writes are idempotent (`ON CONFLICT (order_id) DO NOTHING` or upsert).
3. **Producer & Consumer:**
   - Producer (`kafka/producer.py`): reads sample Olist order rows (from `data/olist_orders_dataset.csv` or `bronze.raw_orders`), serializes JSON events, and publishes to an `olist.orders` topic keyed by `order_id`.
   - Consumer (`kafka/consumer.py`): disables auto-commit (`enable_auto_commit=False`), writes batches/messages idempotently to `bronze.stream_orders` in PostgreSQL (`olist_dw`), and commits offsets only after the DB transaction commits.
4. **Verification:**
   - Verify topic creation, producer publishing, consumer DB writes, and duplicate replay idempotency (re-sending events does not create duplicate rows).

## Files to create / touch

- `docker-compose.kafka.yml`
- `docker/kafka/Dockerfile` / `docker/kafka/requirements.txt` (if containerized client is used)
- `sql/07_bronze_stream_orders.sql`
- `kafka/producer.py`
- `kafka/consumer.py`
- `docs/CURRENT_TASK.md`, `docs/PROGRESS.md`, `docs/CONTEXT.md`, `docs/ROADMAP.md`

## Blocker

- Docker Desktop engine must be running for Kafka KRaft container(s).
- Project writes and Docker commands require approval in the agent environment.
- Host PostgreSQL `olist_dw` must be reachable from containers via `host.docker.internal:5432` (and `localhost:5432` for local Python runs).
- Pushing to GitHub must be run manually by the user.

## Definition of done

- Single-node Kafka (KRaft) boots cleanly via `docker compose -f docker-compose.kafka.yml up -d`.
- Producer publishes Olist order events keyed by `order_id` to Kafka.
- Consumer writes idempotently to `bronze.stream_orders` with manual offset commits after DB commit.
- Replaying/duplicating messages produces zero duplicate `order_id` rows in `bronze.stream_orders`.
- Existing batch pipeline (`run_pipeline.py --step all`) and Airflow DAG remain unbroken.
- Changes are committed and pushed on `feature/v3-data-platform`, and `docs/PROGRESS.md` is updated.
