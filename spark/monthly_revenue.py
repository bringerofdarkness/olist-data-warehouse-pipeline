import argparse
import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import BASE_DIR, Config  # noqa: E402

LOGGER = logging.getLogger(__name__)
DEFAULT_JDBC_JAR = "/opt/spark-jars/postgresql-42.7.4.jar"
DEFAULT_OUTPUT_DIR = BASE_DIR / "lake" / "gold" / "monthly_revenue"


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def build_spark_session(app_name: str, master: str, jdbc_jar: str) -> SparkSession:
    builder = SparkSession.builder.appName(app_name).master(master)
    if jdbc_jar and Path(jdbc_jar).is_file():
        builder = builder.config("spark.jars", jdbc_jar).config(
            "spark.driver.extraClassPath", jdbc_jar
        )
    elif jdbc_jar:
        LOGGER.warning("JDBC jar not found at %s; relying on Spark classpath.", jdbc_jar)

    return (
        builder.config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_pg_table(
    spark: SparkSession, jdbc_url: str, table: str, db_user: str, db_password: str
):
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", db_user)
        .option("password", db_password)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def compute_monthly_revenue(order_details_df, final_products_df):
    """Aggregate monthly revenue by category at order-item grain (no payment fan-out)."""
    items = (
        order_details_df.select("order_id", "order_date", "product_id", "price")
        .filter(F.col("order_date").isNotNull() & F.col("price").isNotNull())
    )
    products = final_products_df.select("product_id", "category")

    enriched = items.join(products, on="product_id", how="left").withColumn(
        "category", F.coalesce(F.col("category"), F.lit("unknown"))
    )

    return (
        enriched.withColumn("year", F.date_format(F.col("order_date"), "yyyy"))
        .withColumn("month", F.date_format(F.col("order_date"), "MM"))
        .groupBy("year", "month", "category")
        .agg(
            F.round(F.sum(F.col("price")), 2).alias("monthly_revenue"),
            F.countDistinct(F.col("order_id")).alias("total_orders"),
            F.count(F.lit(1)).alias("total_items"),
        )
        .orderBy("year", "month", "category")
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute monthly revenue by category from Silver tables into partitioned Parquet."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Target Parquet base directory (default: lake/gold/monthly_revenue).",
    )
    parser.add_argument(
        "--master",
        default=os.getenv("SPARK_MASTER", "local[*]"),
        help="Spark master URL (default: local[*]).",
    )
    parser.add_argument(
        "--jdbc-jar",
        default=os.getenv("POSTGRES_JDBC_JAR", DEFAULT_JDBC_JAR),
        help="Path to PostgreSQL JDBC driver JAR.",
    )
    return parser.parse_args()


def main() -> None:
    configure_logging()
    args = parse_args()

    jdbc_url = f"jdbc:postgresql://{Config.DB_HOST}:{Config.DB_PORT}/{Config.DB_NAME}"
    LOGGER.info("Connecting Spark JDBC to %s", jdbc_url)

    spark = build_spark_session(
        app_name="olist_monthly_revenue_parquet",
        master=args.master,
        jdbc_jar=args.jdbc_jar,
    )
    try:
        order_details_df = read_pg_table(
            spark, jdbc_url, "silver.order_details", Config.DB_USER, Config.DB_PASSWORD
        )
        final_products_df = read_pg_table(
            spark, jdbc_url, "silver.final_products", Config.DB_USER, Config.DB_PASSWORD
        )

        monthly_df = compute_monthly_revenue(order_details_df, final_products_df).cache()
        row_count = monthly_df.count()
        if row_count == 0:
            raise ValueError("Computed monthly_revenue dataset is empty.")

        output_path = args.output_dir.resolve()
        output_path.mkdir(parents=True, exist_ok=True)
        LOGGER.info("Writing %d aggregated rows to %s", row_count, output_path)

        (
            monthly_df.write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(str(output_path))
        )
        LOGGER.info("Parquet write complete: %s", output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
