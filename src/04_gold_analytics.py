"""Construção idempotente e validação analítica da camada Gold no Apache Iceberg."""

import os
from pathlib import Path
import sys

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from spark_session import get_spark_session  # noqa: E402


SILVER_TABLE = "local.silver.orders"
GOLD_MONTHLY_CATEGORY_TABLE = "local.gold.sales_monthly_category"
GOLD_STATUS_TABLE = "local.gold.sales_by_status"


def build_gold_tables(spark) -> None:
    """Cria ou substitui de forma idempotente as tabelas analíticas da camada Gold."""

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")

    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {GOLD_MONTHLY_CATEGORY_TABLE}
        USING iceberg
        AS
        SELECT
            DATE_FORMAT(order_date, 'yyyy-MM') AS year_month,
            product_category,
            region,
            COUNT(DISTINCT order_id) AS total_orders,
            SUM(quantity) AS total_units,
            ROUND(SUM(revenue), 2) AS gross_revenue,
            ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2) AS avg_ticket,
            ROUND(AVG(customer_rating), 2) AS avg_customer_rating,
            ROUND(AVG(delivery_days), 2) AS avg_delivery_days,
            current_timestamp() AS _updated_at
        FROM {SILVER_TABLE}
        GROUP BY
            DATE_FORMAT(order_date, 'yyyy-MM'),
            product_category,
            region
        ORDER BY
            year_month,
            product_category,
            region
        """
    )

    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {GOLD_STATUS_TABLE}
        USING iceberg
        AS
        SELECT
            order_status,
            COUNT(DISTINCT order_id) AS total_orders,
            ROUND(SUM(revenue), 2) AS gross_revenue,
            ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2) AS avg_ticket,
            current_timestamp() AS _updated_at
        FROM {SILVER_TABLE}
        GROUP BY
            order_status
        ORDER BY
            total_orders DESC,
            order_status
        """
    )


def validate_gold_tables(spark) -> None:
    """Valida schemas, contagens, rankings, reconciliação financeira e catálogo da camada Gold."""

    print(f"=== SCHEMA DE {GOLD_MONTHLY_CATEGORY_TABLE} ===")
    spark.sql(f"DESCRIBE TABLE {GOLD_MONTHLY_CATEGORY_TABLE}").show(20, truncate=False)

    print(f"=== SCHEMA DE {GOLD_STATUS_TABLE} ===")
    spark.sql(f"DESCRIBE TABLE {GOLD_STATUS_TABLE}").show(20, truncate=False)

    monthly_count = spark.table(GOLD_MONTHLY_CATEGORY_TABLE).count()
    print(f"=== CONTAGEM DE LINHAS DE {GOLD_MONTHLY_CATEGORY_TABLE}: {monthly_count} ===")
    if monthly_count <= 0:
        raise RuntimeError(f"Tabela {GOLD_MONTHLY_CATEGORY_TABLE} está vazia.")

    null_checks = spark.sql(
        f"""
        SELECT COUNT(*) AS invalid_rows
        FROM {GOLD_MONTHLY_CATEGORY_TABLE}
        WHERE year_month IS NULL
           OR product_category IS NULL
           OR region IS NULL
           OR gross_revenue IS NULL
           OR total_orders <= 0
        """
    ).first()["invalid_rows"]
    if null_checks != 0:
        raise RuntimeError(
            f"Foram encontradas {null_checks} linhas inválidas em {GOLD_MONTHLY_CATEGORY_TABLE}."
        )

    print(f"=== TOP 10 MAIOR GROSS_REVENUE EM {GOLD_MONTHLY_CATEGORY_TABLE} ===")
    spark.sql(
        f"""
        SELECT
            year_month,
            product_category,
            region,
            total_orders,
            total_units,
            gross_revenue,
            avg_ticket,
            avg_customer_rating,
            avg_delivery_days,
            _updated_at
        FROM {GOLD_MONTHLY_CATEGORY_TABLE}
        ORDER BY gross_revenue DESC, year_month, product_category, region
        LIMIT 10
        """
    ).show(10, truncate=False)

    print(f"=== TODOS OS REGISTROS DE {GOLD_STATUS_TABLE} ===")
    status_df = spark.sql(
        f"""
        SELECT
            order_status,
            total_orders,
            gross_revenue,
            avg_ticket,
            _updated_at
        FROM {GOLD_STATUS_TABLE}
        ORDER BY total_orders DESC, order_status
        """
    )
    status_df.show(20, truncate=False)
    status_count = status_df.count()
    if status_count <= 0:
        raise RuntimeError(f"Tabela {GOLD_STATUS_TABLE} está vazia.")

    print("=== VERIFICAÇÃO DE CONSISTÊNCIA (SILVER vs GOLD) ===")
    consistency_df = spark.sql(
        f"""
        WITH silver_totals AS (
            SELECT
                COUNT(DISTINCT order_id) AS silver_orders,
                ROUND(SUM(revenue), 2) AS silver_revenue
            FROM {SILVER_TABLE}
        ),
        comparisons AS (
            SELECT
                '{SILVER_TABLE}' AS table_name,
                silver_orders AS total_orders,
                silver_revenue AS total_revenue,
                0.00 AS diff_vs_silver
            FROM silver_totals
            UNION ALL
            SELECT
                '{GOLD_MONTHLY_CATEGORY_TABLE}' AS table_name,
                SUM(m.total_orders) AS total_orders,
                ROUND(SUM(m.gross_revenue), 2) AS total_revenue,
                ROUND(ROUND(SUM(m.gross_revenue), 2) - s.silver_revenue, 2) AS diff_vs_silver
            FROM {GOLD_MONTHLY_CATEGORY_TABLE} m
            CROSS JOIN silver_totals s
            GROUP BY s.silver_revenue
            UNION ALL
            SELECT
                '{GOLD_STATUS_TABLE}' AS table_name,
                SUM(st.total_orders) AS total_orders,
                ROUND(SUM(st.gross_revenue), 2) AS total_revenue,
                ROUND(ROUND(SUM(st.gross_revenue), 2) - s.silver_revenue, 2) AS diff_vs_silver
            FROM {GOLD_STATUS_TABLE} st
            CROSS JOIN silver_totals s
            GROUP BY s.silver_revenue
        )
        SELECT * FROM comparisons
        """
    )
    consistency_df.show(truncate=False)

    rows = {row["table_name"]: row for row in consistency_df.collect()}
    silver_orders = rows[SILVER_TABLE]["total_orders"]
    cents_tolerance = 0.05

    for table_name in (GOLD_MONTHLY_CATEGORY_TABLE, GOLD_STATUS_TABLE):
        gold_orders = rows[table_name]["total_orders"]
        diff = abs(float(rows[table_name]["diff_vs_silver"]))
        if gold_orders != silver_orders:
            raise RuntimeError(
                f"Divergência de total_orders em {table_name}: {gold_orders} vs Silver {silver_orders}"
            )
        if diff > cents_tolerance:
            raise RuntimeError(
                f"Divergência de receita acima da tolerância de centavos ({cents_tolerance}) em {table_name}: diff={diff}"
            )

    print("=== SHOW TABLES IN local.gold ===")
    gold_tables_df = spark.sql("SHOW TABLES IN local.gold")
    gold_tables_df.show(truncate=False)

    found_tables = {row["tableName"] for row in gold_tables_df.collect()}
    expected_tables = {"sales_monthly_category", "sales_by_status"}
    if not expected_tables.issubset(found_tables):
        raise RuntimeError(
            f"Tabelas esperadas ausentes em local.gold. Encontradas: {sorted(found_tables)}"
        )


def main() -> None:
    spark = get_spark_session("GoldAnalytics")
    try:
        spark.sql("USE local")
        build_gold_tables(spark)
        validate_gold_tables(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
