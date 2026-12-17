# Design: Ingestão na Camada Bronze

## Decisões

1. A sessão será criada exclusivamente por `get_spark_session` em `src/spark_session.py`.
2. O catálogo `local` será definido como catálogo padrão da sessão para que `bronze.orders` resolva para o Hadoop catalog configurado.
3. O CSV será lido com `header=True` e todas as colunas serão convertidas explicitamente com `cast`.
4. A tabela será criada em SQL com `USING iceberg` e `PARTITIONED BY (months(order_date))`; a transformação física da partição será mantida pelo Iceberg.
5. A carga será feita com `dataframe.writeTo("bronze.orders").append()`.
6. A conclusão exige a inspeção de `DESCRIBE TABLE`, contagem de 5.000 linhas, primeiro snapshot e partições Iceberg.

## Fluxo

```text
data/raw/ecommerce_sales_analytics_5000.csv
        -> Spark DataFrame com casts explícitos
        -> bronze.orders (Iceberg, months(order_date))
        -> schema, count, snapshot e partitions
```

## Qualidade e segurança

- A contagem final deve ser exatamente 5.000.
- A coluna `_ingested_at` deve ser `TIMESTAMP`.
- O warehouse só será acessado pelas APIs SQL/DataFrame do Spark/Iceberg.
