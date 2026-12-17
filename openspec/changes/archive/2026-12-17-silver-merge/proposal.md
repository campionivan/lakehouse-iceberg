# Proposta: Refinamento e Upsert na Camada Silver (`silver-merge`)

## Why

A tabela `local.bronze.orders` acumula eventos brutos em modo *append-only*, contendo tanto registros históricos sem `order_status` (`NULL`) quanto reenvios/atualizações de pedidos existentes (como os pedidos `10001` e `10002` do Lote 2). Precisamos materializar a camada Silver (`local.silver.orders`) com dados deduplicados, nulos padronizados e suporte transacional idempotente via `MERGE INTO` do Apache Iceberg.

## What Changes

- Criação do script `src/03_silver_merge.py` utilizando `get_spark_session` de `src/spark_session.py` e catálogo qualificado `local`.
- Criação da tabela Iceberg `local.silver.orders` com o mesmo schema de `local.bronze.orders` (incluindo `order_status` e `_ingested_at`) e particionamento oculto `PARTITIONED BY (months(order_date))`.
- Construção da temp view `staged_orders` a partir de `local.bronze.orders` aplicando:
  - Deduplicação por `order_id` via `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC, order_date DESC) = 1`.
  - Tratamento de nulos em `order_status` com `COALESCE(order_status, 'LEGACY') AS order_status`.
- Execução de `MERGE INTO local.silver.orders` atualizando registros existentes apenas quando `source._ingested_at > target._ingested_at` e inserindo novos pedidos.
- Validação em terminal de contagem total (`5002`), amostra de pedidos-chave (`10001`, `10002`, `10003`, `99001`, `99002`), distribuição por `order_status` e histórico de snapshots exibindo a operação `merge` (ou `overwrite`/`append` conforme metadado de snapshot do Iceberg para merge).
- Registro de governança do prompt em `docs/prompts/prompt-005-silver-merge.md`.

## Capabilities

### New Capabilities

Nenhuma spec formal em `openspec/specs/` (`skip_specs: true`, seguindo o padrão das etapas anteriores do repositório).

### Modified Capabilities

Nenhuma.

## Impact

- Novo script `src/03_silver_merge.py`.
- Nova tabela Iceberg `local.silver.orders` gerenciada exclusivamente via Spark/Iceberg no warehouse `warehouse_spark/`.
- Novo registro de prompt `docs/prompts/prompt-005-silver-merge.md`.
