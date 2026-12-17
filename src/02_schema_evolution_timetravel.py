"""Demonstra evolução de schema, append do Lote 2 e Time Travel em Iceberg."""

from pathlib import Path
import sys
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, StructField, StructType

SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from spark_session import get_spark_session  # noqa: E402


TABLE_NAME = "local.bronze.orders"


def build_batch_two(spark: SparkSession) -> DataFrame:
    """Cria quatro linhas compatíveis com o schema Bronze evoluído."""

    batch_schema = StructType(
        [
            StructField("order_id", IntegerType(), False),
            StructField("order_date", DateType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("product_category", StringType(), False),
            StructField("region", StringType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("unit_price", DoubleType(), False),
            StructField("discount", DoubleType(), False),
            StructField("payment_method", StringType(), False),
            StructField("delivery_days", IntegerType(), False),
            StructField("customer_rating", DoubleType(), False),
            StructField("revenue", DoubleType(), False),
            StructField("order_status", StringType(), True),
        ]
    )
    rows = [
        (10001, date(2022, 1, 1), 1102, "Beauty", "South", 7, 373.65, 0.28, "Wallet", 10, 4.7, 1883.20, "DELIVERED"),
        (10002, date(2022, 1, 2), 1435, "Clothing", "South", 7, 47.74, 0.09, "Card", 6, 3.9, 304.10, "DELIVERED"),
        (99001, date(2026, 12, 17), 9001, "Electronics", "West", 1, 899.90, 0.00, "Card", 3, 5.0, 899.90, "PROCESSING"),
        (99002, date(2026, 12, 17), 9002, "Home", "North", 2, 120.00, 0.10, "Pix", 5, 4.5, 216.00, "PROCESSING"),
    ]
    return spark.createDataFrame(rows, batch_schema).withColumn("_ingested_at", current_timestamp())


def main() -> None:
    spark = get_spark_session("SchemaEvolutionTimeTravel")
    try:
        first_snapshot = spark.sql(
            f"SELECT snapshot_id FROM {TABLE_NAME}.snapshots ORDER BY committed_at LIMIT 1"
        ).first()
        if first_snapshot is None:
            raise RuntimeError("Nenhum snapshot encontrado antes da evolução do schema")
        first_snapshot_id = first_snapshot["snapshot_id"]
        print(f"=== SNAPSHOT INICIAL (LOTE 1): {first_snapshot_id} ===")

        if "order_status" not in spark.table(TABLE_NAME).columns:
            spark.sql(f"ALTER TABLE {TABLE_NAME} ADD COLUMN order_status STRING")
        build_batch_two(spark).writeTo(TABLE_NAME).append()

        print("=== SCHEMA ATUALIZADO ===")
        spark.sql(f"DESCRIBE TABLE {TABLE_NAME}").show(truncate=False)

        total_rows = spark.table(TABLE_NAME).count()
        print(f"=== CONTAGEM ATUAL: {total_rows} ===")
        if total_rows != 5004:
            raise RuntimeError(f"Contagem inesperada: {total_rows}; esperado: 5004")

        print("=== AMOSTRA DE EVOLUÇÃO ===")
        spark.sql(
            f"SELECT order_id, order_status, _ingested_at FROM {TABLE_NAME} "
            "WHERE order_id IN (10001, 10002, 10003, 99001) "
            "ORDER BY order_id, _ingested_at"
        ).show(truncate=False)

        print("=== HISTÓRICO DE SNAPSHOTS ===")
        spark.sql(
            f"SELECT committed_at, snapshot_id, operation, summary "
            f"FROM {TABLE_NAME}.snapshots ORDER BY committed_at"
        ).show(truncate=False)

        print(f"=== TIME TRAVEL: VERSION AS OF {first_snapshot_id} ===")
        past_count = spark.sql(
            f"SELECT COUNT(*) AS total_no_passado FROM {TABLE_NAME} VERSION AS OF {first_snapshot_id}"
        ).first()["total_no_passado"]
        print(f"total_no_passado={past_count}")
        if past_count != 5000:
            raise RuntimeError(f"Time Travel inesperado: {past_count}; esperado: 5000")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
