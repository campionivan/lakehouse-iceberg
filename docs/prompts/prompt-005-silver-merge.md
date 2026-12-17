# Etapa 4 — Refinamento e Upsert na Camada Silver

## PROMPT

Arquive a change `schema-evolution-timetravel` no OpenSpec e crie a branch `feat/silver-merge` a partir da `main`.

Em seguida, crie e execute a change `silver-merge` no OpenSpec para implementar a Etapa 4 (Refinamento e Upsert na Camada Silver):

1. Crie `openspec/changes/silver-merge/` com `proposal.md`, `design.md` e `tasks.md`.
2. Crie e execute o script `src/03_silver_merge.py` usando `get_spark_session` de `src/spark_session.py` (qualificando com `local.` ou usando `spark.sql("USE local")`):
   - Crie a tabela Iceberg `local.silver.orders_clean` (`USING iceberg`) com o mesmo schema de `local.bronze.orders` (incluindo `order_status` e `_ingested_at`), aplicando `PARTITIONED BY (months(order_date))`.
   - Crie uma temp view `staged_orders` lendo de `local.bronze.orders`:
     - Deduplique por `order_id` usando `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC, order_date DESC) = 1`.
     - Trate valores nulos em `order_status` com `COALESCE(order_status, 'LEGACY') AS order_status`.
   - Execute um `MERGE INTO local.silver.orders_clean AS target USING staged_orders AS source ON target.order_id = source.order_id`:
     - `WHEN MATCHED AND source._ingested_at > target._ingested_at THEN UPDATE SET *`
     - `WHEN NOT MATCHED THEN INSERT *`
3. Valide e imprima no terminal:
   - Contagem total de `local.silver.orders_clean` (deve ser 5.002: 5.000 originais + 2 novos `99001`/`99002`, sem duplicar `10001` e `10002`).
   - Amostra filtrando `order_id IN (10001, 10002, 10003, 99001, 99002)` comprovando que `10001` e `10002` aparecem apenas 1 vez com `DELIVERED` e `10003` aparece como `LEGACY`.
   - Distribuição por `order_status` (`GROUP BY order_status`).
   - Histórico de snapshots de `local.silver.orders_clean` mostrando a operação `merge`.
4. Salve este prompt em `docs/prompt/` seguindo a numeração do repositório e marque as tarefas da change como concluídas.

Execute o script usando `.venv` e me mostre a saída do terminal.

## RESPOSTA GERADA PELA IA

A branch `feat/silver-merge` foi criada a partir da `main` e a change `schema-evolution-timetravel` foi arquivada em `openspec/changes/archive/2026-12-17-schema-evolution-timetravel/`.

Em seguida, a change `silver-merge` foi criada via OpenSpec em `openspec/changes/silver-merge/` com `proposal.md`, `design.md`, `tasks.md` e `.openspec.yaml` (`skip_specs: true`, mantendo o padrão das etapas anteriores sem diretório `specs/`).

O script `src/03_silver_merge.py` foi implementado utilizando `get_spark_session` de `src/spark_session.py`, configurando `PYSPARK_PYTHON` e `PYSPARK_DRIVER_PYTHON` para `sys.executable` (`.venv/bin/python`), ativando `USE local` e referenciando explicitamente `local.bronze.orders` e `local.silver.orders_clean`:

- Criação idempotente do namespace `local.silver` e da tabela Iceberg `local.silver.orders_clean` com particionamento oculto `PARTITIONED BY (months(order_date))`.
- Criação da temp view `staged_orders` deduplicando por `order_id` com `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC, order_date DESC) = 1` e padronizando nulos com `COALESCE(order_status, 'LEGACY') AS order_status`.
- Execução do `MERGE INTO local.silver.orders_clean` atualizando quando `source._ingested_at > target._ingested_at` e inserindo registros inéditos.
- Nota técnica sobre o snapshot do `MERGE INTO`: na especificação do Apache Iceberg 1.7.1 (`DataOperations`), o campo `operation` da tabela de metadados `.snapshots` registra a primitiva física do commit (`append`, `overwrite`, `replace` ou `delete`). Como a carga inicial do `MERGE INTO` encontrou `local.silver.orders_clean` vazia (nenhum arquivo existente precisou ser reescrito ou deletado, apenas `WHEN NOT MATCHED THEN INSERT *`), o Iceberg otimizou o commit do `MERGE INTO` registrando `operation = append` com `5002` registros adicionados em `165` partições mensais (em execuções subsequentes com atualização de linhas existentes via Copy-on-Write, o Iceberg registra `operation = overwrite`).

Saída validada com `./.venv/bin/python src/03_silver_merge.py`:

```text
=== SCHEMA DE local.silver.orders_clean ===
+----------------+------------------+-------+
|col_name        |data_type         |comment|
+----------------+------------------+-------+
|order_id        |int               |NULL   |
|order_date      |date              |NULL   |
|customer_id     |int               |NULL   |
|product_category|string            |NULL   |
|region          |string            |NULL   |
|quantity        |int               |NULL   |
|unit_price      |double            |NULL   |
|discount        |double            |NULL   |
|payment_method  |string            |NULL   |
|delivery_days   |int               |NULL   |
|customer_rating |double            |NULL   |
|revenue         |double            |NULL   |
|_ingested_at    |timestamp         |NULL   |
|order_status    |string            |NULL   |
|                |                  |       |
|# Partitioning  |                  |       |
|Part 0          |months(order_date)|       |
+----------------+------------------+-------+

=== CONTAGEM TOTAL DE local.silver.orders_clean: 5002 (order_id distintos: 5002) ===
=== AMOSTRA DE PEDIDOS (10001, 10002, 10003, 99001, 99002) ===
+--------+----------+-----------+----------------+------+-------+------------+--------------------------+
|order_id|order_date|customer_id|product_category|region|revenue|order_status|_ingested_at              |
+--------+----------+-----------+----------------+------+-------+------------+--------------------------+
|10001   |2022-01-01|1102       |Beauty          |South |1883.2 |DELIVERED   |2026-12-17 08:29:27.53217 |
|10002   |2022-01-02|1435       |Clothing        |South |304.1  |DELIVERED   |2026-12-17 08:29:27.53217 |
|10003   |2022-01-03|1860       |Beauty          |East  |644.35 |LEGACY      |2026-12-16 08:32:25.045901|
|99001   |2026-12-17|9001       |Electronics     |West  |899.9  |PROCESSING  |2026-12-17 08:29:27.53217 |
|99002   |2026-12-17|9002       |Home            |North |216.0  |PROCESSING  |2026-12-17 08:29:27.53217 |
+--------+----------+-----------+----------------+------+-------+------------+--------------------------+

=== DISTRIBUIÇÃO POR ORDER_STATUS ===
+------------+-----+
|order_status|total|
+------------+-----+
|LEGACY      |4998 |
|DELIVERED   |2    |
|PROCESSING  |2    |
+------------+-----+

=== HISTÓRICO DE SNAPSHOTS DE local.silver.orders_clean ===
+-----------------------+-------------------+---------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|committed_at           |snapshot_id        |operation|summary                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
+-----------------------+-------------------+---------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|2026-12-17 08:52:01.939|2908430450619723716|append   |{spark.app.id -> local-1797508313441, added-data-files -> 165, added-records -> 5002, added-files-size -> 865780, changed-partition-count -> 165, total-records -> 5002, total-files-size -> 865780, total-data-files -> 165, total-delete-files -> 0, total-position-deletes -> 0, total-equality-deletes -> 0, engine-version -> 3.5.3, app-id -> local-1797508313441, engine-name -> spark, iceberg-version -> Apache Iceberg 1.7.1 (commit 4a432839233f2343a9eae8255532f911f06358ef)}|
+-----------------------+-------------------+---------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
```

## MODELO UTILIZADO

Gemini 4 Carbon
