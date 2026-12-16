"""Inicializa e valida os namespaces do catálogo Iceberg local."""

from pathlib import Path
import sys

from pyspark.sql import SparkSession

SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from spark_session import get_spark_session  # noqa: E402


NAMESPACES = ("bronze", "silver", "gold")
RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"


def main() -> None:
    spark: SparkSession = get_spark_session("SetupCatalog")
    try:
        print("=== Criando namespaces ===")
        for namespace in NAMESPACES:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS local.{namespace}")
            print(f"namespace garantido: {namespace}")

        print("=== SHOW NAMESPACES ===")
        namespaces = spark.sql("SHOW NAMESPACES IN local")
        namespaces.show(truncate=False)

        found = {row.namespace for row in namespaces.collect()}
        missing = set(NAMESPACES) - found
        if missing:
            raise RuntimeError(f"Namespaces não encontrados após a criação: {sorted(missing)}")
        print(f"Validação concluída: {len(NAMESPACES)} namespaces disponíveis.")

        csv_files = sorted(RAW_DIR.glob("*.csv"))
        if not csv_files:
            raise FileNotFoundError(f"Nenhum CSV encontrado em {RAW_DIR}")
        for csv_path in csv_files:
            print(f"=== Inspeção CSV: {csv_path.name} ===")
            dataframe = (
                spark.read.option("header", True)
                .option("inferSchema", True)
                .csv(str(csv_path))
            )
            print(f"Arquivo: {csv_path.name}")
            print(f"Colunas: {dataframe.columns}")
            print("Tipos inferidos:")
            dataframe.printSchema()
            print("5 primeiras linhas:")
            dataframe.show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
