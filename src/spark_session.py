"""Configuração compartilhada da sessão Spark com catálogo Iceberg local."""

from pathlib import Path

from pyspark.sql import SparkSession


ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1"
WAREHOUSE_PATH = (Path(__file__).resolve().parents[1] / "warehouse_spark").resolve()


def get_spark_session(app_name: str = "LakehouseIceberg") -> SparkSession:
    """Cria ou recupera uma sessão Spark configurada para o catálogo Iceberg local."""

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", ICEBERG_RUNTIME)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", str(WAREHOUSE_PATH))
        .getOrCreate()
    )
