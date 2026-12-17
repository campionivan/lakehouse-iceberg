"""Ingere o CSV de vendas na tabela Iceberg bronze.orders."""

from pathlib import Path
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType

SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from spark_session import get_spark_session  # noqa: E402


RAW_FILE = Path(__file__).resolve().parents[1] / "data" / "raw" / "ecommerce_sales_analytics_5000.csv"
TABLE_NAME = "bronze.orders"


def cast_source_columns(dataframe: DataFrame) -> DataFrame:
    """Aplica o schema Bronze explicitamente e adiciona a auditoria de ingestão."""

    casts = {
        "order_id": IntegerType(),
        "order_date": DateType(),
        "customer_id": IntegerType(),
        "product_category": StringType(),
        "region": StringType(),
        "quantity": IntegerType(),
        "unit_price": DoubleType(),
        "discount": DoubleType(),
        "payment_method": StringType(),
        "delivery_days": IntegerType(),
        "customer_rating": DoubleType(),
        "revenue": DoubleType(),
    }
    result = dataframe
    for column_name, data_type in casts.items():
        if column_name == "order_date":
            # O arquivo usa M/d/yyyy; o resultado continua sendo um DATE explícito.
            result = result.withColumn(column_name, to_date(col(column_name), "M/d/yyyy").cast(data_type))
        else:
            result = result.withColumn(column_name, col(column_name).cast(data_type))
    return result.withColumn("_ingested_at", current_timestamp())


def main() -> None:
    spark: SparkSession = get_spark_session("IngestBronze")
    spark.conf.set("spark.sql.defaultCatalog", "local")
    try:
        source = spark.read.option("header", True).csv(str(RAW_FILE))
        orders = cast_source_columns(source)

        spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                order_id INT,
                order_date DATE,
                customer_id INT,
                product_category STRING,
                region STRING,
                quantity INT,
                unit_price DOUBLE,
                discount DOUBLE,
                payment_method STRING,
                delivery_days INT,
                customer_rating DOUBLE,
                revenue DOUBLE,
                _ingested_at TIMESTAMP
            ) USING iceberg
            PARTITIONED BY (months(order_date))"""
        )
        orders.writeTo(TABLE_NAME).append()

        print("=== DESCRIBE TABLE bronze.orders ===")
        spark.sql(f"DESCRIBE TABLE {TABLE_NAME}").show(truncate=False)

        total_rows = spark.table(TABLE_NAME).count()
        print(f"=== CONTAGEM TOTAL: {total_rows} ===")
        if total_rows != 5000:
            raise RuntimeError(f"Contagem inesperada em {TABLE_NAME}: {total_rows}; esperado: 5000")

        print("=== PRIMEIRO SNAPSHOT ===")
        spark.sql(
            f"SELECT committed_at, snapshot_id, operation, summary "
            f"FROM {TABLE_NAME}.snapshots ORDER BY committed_at LIMIT 1"
        ).show(truncate=False)

        print("=== PARTIÇÕES FÍSICAS ===")
        spark.sql(f"SELECT * FROM {TABLE_NAME}.partitions").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
