# Etapa 2 — Ingestão na Camada Bronze

## PROMPT

Arquive a change `setup-spark-catalog` e crie a branch `feat/bronze-ingestion` a partir da `main`.

Em seguida, crie e execute a change `bronze-ingestion` no OpenSpec para implementar a Etapa 2 (Ingestão na Camada Bronze):

1. Crie `openspec/changes/bronze-ingestion/` com `proposal.md`, `design.md` e `tasks.md`.
2. Crie e execute o script `src/01_ingest_bronze.py` usando `get_spark_session` de `src/spark_session.py`:
   - Leia `data/raw/ecommerce_sales_analytics_5000.csv` com `header=True`.
   - Faça o cast explícito das colunas para evitar tipos incorretos:
     - `order_id` (`INT`), `order_date` (`DATE`), `customer_id` (`INT`), `product_category` (`STRING`), `region` (`STRING`), `quantity` (`INT`), `unit_price` (`DOUBLE`), `discount` (`DOUBLE`), `payment_method` (`STRING`), `delivery_days` (`INT`), `customer_rating` (`DOUBLE`), `revenue` (`DOUBLE`).
   - Adicione a coluna de auditoria `_ingested_at` (`TIMESTAMP`) usando `current_timestamp()`.
   - Crie a tabela Iceberg `bronze.orders` (`USING iceberg`) aplicando **Hidden Partitioning** com `PARTITIONED BY (months(order_date))`.
   - Insira os dados na tabela com `.writeTo("bronze.orders").append()`.
3. Valide e exiba no terminal:
   - O schema da tabela (`DESCRIBE TABLE bronze.orders`).
   - A contagem total de linhas inseridas (deve ser 5.000).
   - O primeiro snapshot criado (`SELECT committed_at, snapshot_id, operation, summary FROM bronze.orders.snapshots`).
   - As partições físicas geradas automaticamente (`SELECT * FROM bronze.orders.partitions`).

Execute o script usando `.venv` e me mostre a saída do terminal.

@/Users/mac/www/lakehouse-iceberg/.gitignore

## RESPOSTA GERADA PELA IA

A branch `feat/bronze-ingestion` foi posicionada a partir de `main`. A change anterior foi arquivada em `openspec/changes/archive/2026-12-16-setup-spark-catalog/`.

O CLI `openspec` não estava disponível no ambiente, então os artefatos `spec-driven` foram criados manualmente e a limitação foi preservada no registro. A nova change foi criada em `openspec/changes/bronze-ingestion/`, com proposta, design e tarefas concluídas.

Foi criado e executado `src/01_ingest_bronze.py` com o interpretador `/Users/mac/www/lakehouse-iceberg/.venv/bin/python`. Como o CSV usa datas no formato `M/d/yyyy`, o script usa `to_date(..., "M/d/yyyy")` e mantém o tipo final `DATE` antes de gravar.

Saída validada:

```text
=== DESCRIBE TABLE bronze.orders ===
order_id int
order_date date
customer_id int
product_category string
region string
quantity int
unit_price double
discount double
payment_method string
delivery_days int
customer_rating double
revenue double
_ingested_at timestamp
# Partitioning: months(order_date)

=== CONTAGEM TOTAL: 5000 ===
=== PRIMEIRO SNAPSHOT ===
operation: append
added-records: 5000
changed-partition-count: 165
engine-version: 3.5.3
iceberg-version: Apache Iceberg 1.7.1

=== PARTIÇÕES FÍSICAS ===
165 partições mensais foram geradas automaticamente; a saída exibiu as 20 primeiras.
``` 
