import argparse
import csv
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import Config  # noqa: E402

LOGGER = logging.getLogger(__name__)


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def ensure_topic(bootstrap_servers: str, topic: str, num_partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    if topic in metadata.topics:
        return

    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=num_partitions, replication_factor=1)]
    )
    for topic_name, future in futures.items():
        try:
            future.result()
            LOGGER.info("Created Kafka topic: %s (partitions=%d)", topic_name, num_partitions)
        except Exception as exc:
            # Topic may have been auto-created concurrently.
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def load_order_rows(csv_path: Path, offset: int, limit: int) -> list[dict]:
    if not csv_path.is_file():
        raise FileNotFoundError(f"Orders CSV not found: {csv_path}")

    rows: list[dict] = []
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for idx, row in enumerate(reader):
            if idx < offset:
                continue
            rows.append(row)
            if limit > 0 and len(rows) >= limit:
                break
    return rows


def publish_orders(
    bootstrap_servers: str,
    topic: str,
    rows: list[dict],
    delay_ms: int = 0,
) -> tuple[int, int]:
    ensure_topic(bootstrap_servers, topic)
    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})

    delivered = 0
    failed = 0
    partition_counts: dict[int, int] = {}

    def on_delivery(err, msg) -> None:
        nonlocal delivered, failed
        if err is not None:
            failed += 1
            LOGGER.error("Delivery failed: %s", err)
            return
        delivered += 1
        part = msg.partition()
        partition_counts[part] = partition_counts.get(part, 0) + 1

    for row in rows:
        order_id = row.get("order_id")
        if not order_id:
            continue

        payload = {
            **row,
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
        }
        producer.produce(
            topic=topic,
            key=order_id.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.poll(0)

        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)

    remaining = producer.flush(timeout=30)
    if remaining > 0 or failed > 0:
        raise RuntimeError(
            f"Kafka produce incomplete: failed={failed}, unflushed={remaining}"
        )

    LOGGER.info(
        "Published %d order events to topic '%s' | partitions=%s",
        delivered,
        topic,
        dict(sorted(partition_counts.items())),
    )
    return delivered, failed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish Olist order events to Kafka keyed by order_id."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "olist.orders"),
        help="Target Kafka topic (default: olist.orders).",
    )
    parser.add_argument(
        "--csv-path",
        type=Path,
        default=Config.DATA_DIR / "olist_orders_dataset.csv",
        help="Path to olist_orders_dataset.csv.",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="Zero-based row offset in CSV (default: 0).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Maximum rows to publish; 0 publishes all rows (default: 100).",
    )
    parser.add_argument(
        "--delay-ms",
        type=int,
        default=0,
        help="Optional delay in milliseconds between produced events.",
    )
    return parser.parse_args()


def main() -> None:
    configure_logging()
    args = parse_args()
    rows = load_order_rows(args.csv_path, offset=args.offset, limit=args.limit)
    if not rows:
        LOGGER.warning("No order rows matched offset=%d limit=%d", args.offset, args.limit)
        return

    publish_orders(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        rows=rows,
        delay_ms=args.delay_ms,
    )


if __name__ == "__main__":
    main()
