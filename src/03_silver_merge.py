"""Refinamento, deduplicação e upsert transacional (MERGE INTO) na camada Silver."""

import os
from pathlib import Path
import sys

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from spark_session import get_spark_session  # noqa: E402


BRONZE_TABLE = "local.bronze.orders"
SILVER_TABLE = "local.silver.orders"


def create_silver_table(spark) -> None:
    """Garante a existência da tabela Iceberg Silver com particionamento oculto mensal."""

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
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
            _ingested_at TIMESTAMP,
            order_status STRING
        ) USING iceberg
        PARTITIONED BY (months(order_date))
        """
    )


def create_staged_orders_view(spark) -> None:
    """Cria a temp view staged_orders deduplicada por order_id e com nulos tratados."""

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW staged_orders AS
        WITH ranked_orders AS (
            SELECT
                order_id,
                order_date,
                customer_id,
                product_category,
                region,
                quantity,
                unit_price,
                discount,
                payment_method,
                delivery_days,
                customer_rating,
                revenue,
                _ingested_at,
                COALESCE(order_status, 'LEGACY') AS order_status,
                ROW_NUMBER() OVER (
                    PARTITION BY order_id
                    ORDER BY _ingested_at DESC, order_date DESC
                ) AS rn
            FROM {BRONZE_TABLE}
        )
        SELECT
            order_id,
            order_date,
            customer_id,
            product_category,
            region,
            quantity,
            unit_price,
            discount,
            payment_method,
            delivery_days,
            customer_rating,
            revenue,
            _ingested_at,
            order_status
        FROM ranked_orders
        WHERE rn = 1
        """
    )


def run_silver_merge(spark) -> None:
    """Executa o MERGE INTO idempotente de staged_orders para local.silver.orders."""

    spark.sql(
        f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING staged_orders AS source
        ON target.order_id = source.order_id
        WHEN MATCHED AND source._ingested_at > target._ingested_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def validate_silver(spark) -> None:
    """Valida schema, contagem, amostra de registros-chave, distribuição e snapshots."""

    print(f"=== SCHEMA DE {SILVER_TABLE} ===")
    spark.sql(f"DESCRIBE TABLE {SILVER_TABLE}").show(25, truncate=False)

    total_rows = spark.table(SILVER_TABLE).count()
    distinct_orders = spark.sql(f"SELECT COUNT(DISTINCT order_id) AS c FROM {SILVER_TABLE}").first()["c"]
    null_statuses = spark.sql(
        f"SELECT COUNT(*) AS c FROM {SILVER_TABLE} WHERE order_status IS NULL"
    ).first()["c"]

    print(f"=== CONTAGEM TOTAL DE {SILVER_TABLE}: {total_rows} (order_id distintos: {distinct_orders}) ===")
    if total_rows != 5002:
        raise RuntimeError(f"Contagem inesperada em {SILVER_TABLE}: {total_rows}; esperado: 5002")
    if distinct_orders != 5002:
        raise RuntimeError(f"Duplicidade detectada em {SILVER_TABLE}: {distinct_orders} IDs distintos")
    if null_statuses != 0:
        raise RuntimeError(f"Encontrados {null_statuses} registros com order_status nulo em {SILVER_TABLE}")

    print("=== AMOSTRA DE PEDIDOS (10001, 10002, 10003, 99001, 99002) ===")
    sample_df = spark.sql(
        f"""
        SELECT order_id, order_date, customer_id, product_category, region, revenue, order_status, _ingested_at
        FROM {SILVER_TABLE}
        WHERE order_id IN (10001, 10002, 10003, 99001, 99002)
        ORDER BY order_id
        """
    )
    sample_df.show(truncate=False)

    sample_rows = {row["order_id"]: row["order_status"] for row in sample_df.collect()}
    expected_sample = {
        10001: "DELIVERED",
        10002: "DELIVERED",
        10003: "LEGACY",
        99001: "PROCESSING",
        99002: "PROCESSING",
    }
    if sample_df.count() != 5 or sample_rows != expected_sample:
        raise RuntimeError(f"Amostra inesperada: {sample_rows}; esperado: {expected_sample}")

    print("=== DISTRIBUIÇÃO POR ORDER_STATUS ===")
    spark.sql(
        f"""
        SELECT order_status, COUNT(*) AS total
        FROM {SILVER_TABLE}
        GROUP BY order_status
        ORDER BY total DESC, order_status
        """
    ).show(truncate=False)

    print(f"=== HISTÓRICO DE SNAPSHOTS DE {SILVER_TABLE} ===")
    spark.sql(
        f"""
        SELECT committed_at, snapshot_id, operation, summary
        FROM {SILVER_TABLE}.snapshots
        ORDER BY committed_at
        """
    ).show(truncate=False)


def main() -> None:
    spark = get_spark_session("SilverMergeOrders")
    try:
        spark.sql("USE local")
        create_silver_table(spark)
        create_staged_orders_view(spark)
        run_silver_merge(spark)
        validate_silver(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
