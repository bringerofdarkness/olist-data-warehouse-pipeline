import argparse
import json
import logging
import os
import signal
import sys
import time
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, KafkaError
from psycopg2.extras import execute_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import Config  # noqa: E402

LOGGER = logging.getLogger(__name__)
DDL_FILE = Config.SQL_DIR / "07_bronze_stream_orders.sql"

INSERT_SQL = """
INSERT INTO bronze.stream_orders (
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    event_timestamp
) VALUES %s
ON CONFLICT (order_id) DO NOTHING
RETURNING order_id;
"""


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def get_db_connection():
    return psycopg2.connect(
        dbname=Config.DB_NAME,
        user=Config.DB_USER,
        password=Config.DB_PASSWORD,
        host=Config.DB_HOST,
        port=Config.DB_PORT,
    )


def ensure_stream_table(conn) -> None:
    if not DDL_FILE.is_file():
        raise FileNotFoundError(f"Stream table DDL not found: {DDL_FILE}")
    ddl = DDL_FILE.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(ddl)
    conn.commit()


def message_to_record(msg) -> tuple:
    payload = json.loads(msg.value().decode("utf-8"))
    order_id = payload.get("order_id")
    if not order_id:
        raise ValueError(
            f"Missing order_id in message topic={msg.topic()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )

    return (
        order_id,
        payload.get("customer_id"),
        payload.get("order_status"),
        payload.get("order_purchase_timestamp"),
        payload.get("order_approved_at"),
        payload.get("order_delivered_carrier_date"),
        payload.get("order_delivered_customer_date"),
        payload.get("order_estimated_delivery_date"),
        msg.topic(),
        msg.partition(),
        msg.offset(),
        payload.get("event_timestamp"),
    )


def flush_batch(conn, consumer: Consumer, batch: list) -> tuple[int, int]:
    if not batch:
        return 0, 0

    records = [message_to_record(msg) for msg in batch]
    try:
        with conn.cursor() as cursor:
            inserted_rows = execute_values(cursor, INSERT_SQL, records, fetch=True)
        conn.commit()
    except Exception:
        conn.rollback()
        LOGGER.exception("Database write failed; Kafka offsets NOT committed.")
        raise

    # Commit Kafka offsets strictly after PostgreSQL transaction commits.
    consumer.commit(asynchronous=False)
    inserted = len(inserted_rows)
    duplicates = len(records) - inserted
    LOGGER.info(
        "Committed batch=%d | inserted=%d | duplicates_skipped=%d",
        len(records),
        inserted,
        duplicates,
    )
    return inserted, duplicates


def consume_stream(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    batch_size: int,
    idle_exit_seconds: float,
    max_messages: int,
) -> None:
    running = True

    def stop_handler(_signum, _frame) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    conn = get_db_connection()
    conn.autocommit = False
    ensure_stream_table(conn)

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    LOGGER.info(
        "Subscribed to topic '%s' (group=%s, bootstrap=%s)",
        topic,
        group_id,
        bootstrap_servers,
    )

    batch = []
    total_consumed = 0
    total_inserted = 0
    total_duplicates = 0
    last_message_at = time.monotonic()

    try:
        while running:
            if max_messages > 0 and total_consumed >= max_messages:
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                if batch:
                    ins, dup = flush_batch(conn, consumer, batch)
                    total_inserted += ins
                    total_duplicates += dup
                    batch.clear()
                if idle_exit_seconds > 0 and (time.monotonic() - last_message_at) >= idle_exit_seconds:
                    LOGGER.info("Idle timeout (%.1fs) reached; stopping.", idle_exit_seconds)
                    break
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consumer error: {msg.error()}")

            batch.append(msg)
            total_consumed += 1
            last_message_at = time.monotonic()

            if len(batch) >= batch_size or (max_messages > 0 and total_consumed >= max_messages):
                ins, dup = flush_batch(conn, consumer, batch)
                total_inserted += ins
                total_duplicates += dup
                batch.clear()

        if batch:
            ins, dup = flush_batch(conn, consumer, batch)
            total_inserted += ins
            total_duplicates += dup
            batch.clear()
    finally:
        consumer.close()
        conn.close()
        LOGGER.info(
            "Consumer closed | consumed=%d | inserted=%d | duplicates_skipped=%d",
            total_consumed,
            total_inserted,
            total_duplicates,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Idempotent Kafka consumer writing order events to bronze.stream_orders."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "olist.orders"),
        help="Kafka topic to consume (default: olist.orders).",
    )
    parser.add_argument(
        "--group-id",
        default=os.getenv("KAFKA_GROUP_ID", "olist-bronze-orders-consumer"),
        help="Kafka consumer group ID.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=50,
        help="Messages per DB transaction & offset commit (default: 50).",
    )
    parser.add_argument(
        "--idle-exit-seconds",
        type=float,
        default=0.0,
        help="Exit after N idle seconds with no new messages; 0 runs continuously (default: 0).",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Stop after consuming N messages; 0 runs without cap (default: 0).",
    )
    return parser.parse_args()


def main() -> None:
    configure_logging()
    args = parse_args()
    consume_stream(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        batch_size=args.batch_size,
        idle_exit_seconds=args.idle_exit_seconds,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
