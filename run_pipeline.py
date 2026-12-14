import argparse
import logging
import time
from datetime import datetime

import psycopg2

from config import Config
from quality_checks import run_quality_checks

LOGGER = logging.getLogger(__name__)

BRONZE_SOURCES = (
    ("olist_orders_dataset.csv", "bronze.raw_orders"),
    ("olist_order_items_dataset.csv", "bronze.raw_order_items"),
    ("olist_customers_dataset.csv", "bronze.raw_customers"),
    ("olist_products_dataset.csv", "bronze.raw_products"),
    ("product_category_name_translation.csv", "bronze.raw_product_category_translation"),
    ("olist_sellers_dataset.csv", "bronze.raw_sellers"),
    ("olist_order_payments_dataset.csv", "bronze.raw_order_payments"),
)

SQL_STEP_FILES = {
    "schemas": ("00_create_schemas.sql",),
    "silver": ("02_silver_transform.sql",),
    "gold": ("03_gold_model.sql",),
    "views": ("06_bi_views.sql",),
}

PIPELINE_STEPS = ("schemas", "bronze", "silver", "gold", "quality", "views")


def configure_logging():
    Config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = Config.LOG_DIR / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler(log_file, encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )
    LOGGER.info("Log file: %s", log_file)


def get_db_connection():
    return psycopg2.connect(
        dbname=Config.DB_NAME,
        user=Config.DB_USER,
        password=Config.DB_PASSWORD,
        host=Config.DB_HOST,
        port=Config.DB_PORT,
    )


def run_sql_file(conn, filename):
    path = Config.SQL_DIR / filename
    if not path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")

    sql = path.read_text(encoding="utf-8")
    if not sql.strip():
        raise ValueError(f"SQL file is empty: {path}")

    LOGGER.info("Executing SQL: %s", filename)
    start = time.perf_counter()
    with conn.cursor() as cursor:
        cursor.execute(sql)
    LOGGER.info("SQL complete: %s (%.2fs)", filename, time.perf_counter() - start)


def load_bronze(conn):
    with conn.cursor() as cursor:
        for filename, table in BRONZE_SOURCES:
            csv_path = Config.DATA_DIR / filename
            if not csv_path.is_file():
                raise FileNotFoundError(f"Source CSV not found: {csv_path}")

            LOGGER.info("Loading %s -> %s", filename, table)
            cursor.execute(f"TRUNCATE TABLE {table}")
            with csv_path.open("r", encoding="utf-8", newline="") as file:
                cursor.copy_expert(
                    f"COPY {table} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)",
                    file,
                )
            LOGGER.info("Loaded %s rows into %s", cursor.rowcount, table)


def execute_step(conn, step):
    if step == "bronze":
        run_sql_file(conn, "01_bronze_load.sql")
        load_bronze(conn)
        return

    if step == "quality":
        with conn.cursor() as cursor:
            run_quality_checks(cursor)
        return

    for filename in SQL_STEP_FILES[step]:
        run_sql_file(conn, filename)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run the Olist medallion data pipeline."
    )
    parser.add_argument(
        "--step",
        choices=("all",) + PIPELINE_STEPS,
        default="all",
        help="Run one pipeline step, or all steps (default: all).",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    configure_logging()

    steps = PIPELINE_STEPS if args.step == "all" else (args.step,)
    LOGGER.info("Pipeline started | steps=%s", ", ".join(steps))

    conn = None
    try:
        conn = get_db_connection()
        conn.autocommit = False

        for step in steps:
            LOGGER.info("Starting step: %s", step)
            start = time.perf_counter()
            try:
                execute_step(conn, step)
                conn.commit()
            except Exception:
                conn.rollback()
                LOGGER.exception("Step failed: %s", step)
                raise
            LOGGER.info("Finished step: %s (%.2fs)", step, time.perf_counter() - start)

    except Exception:
        LOGGER.exception("Pipeline failed")
        raise
    finally:
        if conn is not None:
            conn.close()
            LOGGER.info("Database connection closed")

    LOGGER.info("Pipeline completed successfully")


if __name__ == "__main__":
    main()
