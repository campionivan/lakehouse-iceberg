# Design: Schema Evolution & Time Travel

## Decisões

1. A sessão será criada por `get_spark_session` e o catálogo será qualificado como `local` em todas as referências.
2. O snapshot mais antigo será capturado de `local.bronze.orders.snapshots` antes do `ALTER TABLE`; ele representa o Lote 1.
3. O schema será evoluído exclusivamente com `ALTER TABLE local.bronze.orders ADD COLUMN order_status STRING`, mantendo a coluna nullable para os dados históricos.
4. O Lote 2 será construído com `createDataFrame`, quatro registros e schema explícito; `_ingested_at` será produzido por `current_timestamp()`.
5. A carga usará `writeTo("local.bronze.orders").append()`.
6. A validação deverá mostrar a nova coluna, 5.004 linhas, os quatro pedidos solicitados, histórico e `VERSION AS OF` retornando 5.000.

## Fluxo

```text
snapshot Lote 1 -> ALTER TABLE -> DataFrame Lote 2 -> append
       |                                      |
       +---------- VERSION AS OF ------------+
```

## Qualidade e segurança

- O script falha se o snapshot inicial não existir ou se a contagem final não for 5.004.
- A amostra deve comprovar `10003.order_status IS NULL` e os status do Lote 2.
- O warehouse será acessado somente pelo Spark/Iceberg.
