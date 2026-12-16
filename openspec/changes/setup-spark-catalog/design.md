# Design: Configuração do catálogo Spark/Iceberg

## Decisões

1. `get_spark_session` será o único ponto de criação da sessão Spark.
2. O catálogo `local` usará `SparkCatalog` com `type=hadoop` e o caminho
   absoluto `<raiz-do-projeto>/warehouse_spark` calculado a partir do módulo.
3. O runtime Iceberg será carregado com
   `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1`.
4. Os namespaces serão criados com `CREATE NAMESPACE IF NOT EXISTS` e validados
   por `SHOW NAMESPACES IN local`.
5. A inspeção do CSV usará `spark.read.option("header", True).option("inferSchema", True)`;
   a saída exibirá nome do arquivo, colunas, schema inferido e cinco registros.

## Fluxo

```text
data/raw/*.csv -> SparkSession compartilhada -> catálogo local Hadoop
                                      -> bronze / silver / gold
```

## Validações

- versão instalada do PySpark deve ser 3.5.3;
- os três namespaces devem aparecer no `SHOW NAMESPACES`;
- o CSV deve ter schema inferido e cinco linhas impressas;
- nenhum arquivo de `warehouse_spark/` será criado ou alterado diretamente.
