# Design: Refinamento e Upsert na Camada Silver (`silver-merge`)

## Context

`local.bronze.orders` contém 5.004 linhas após a Etapa 3: 5.000 registros do Lote 1 (`order_status IS NULL`) e 4 registros do Lote 2 (`10001` e `10002` atualizados para `DELIVERED`, além de `99001` e `99002` novos com `PROCESSING`). Ver `proposal.md` para motivação. Todas as operações devem usar `get_spark_session` de `src/spark_session.py`, Python de `.venv` e SQL/APIs Iceberg sobre o catálogo `local`, sem manipulação manual em `warehouse_spark/`.

## Goals / Non-Goals

**Goals:**
- Criar `local.silver.orders` (`USING iceberg`) com schema idêntico ao de `local.bronze.orders` e particionamento oculto `PARTITIONED BY (months(order_date))`.
- Garantir unicidade por `order_id` na view temporária `staged_orders`, priorizando o registro mais recente (`ORDER BY _ingested_at DESC, order_date DESC`).
- Padronizar `order_status` nulo como `'LEGACY'` via `COALESCE(order_status, 'LEGACY')`.
- Realizar upsert transacional e idempotente com `MERGE INTO local.silver.orders`.
- Validar cardinalidade (`5002`), registros-chave, distribuição por `order_status` e histórico de snapshots.

**Non-Goals:**
- Agregações analíticas de negócio (reservadas para a camada Gold).
- Remoção física ou alteração dos registros brutos em `local.bronze.orders`.

## Decisions

1. **Qualificação explícita do catálogo `local`**:
   - Executar `spark.sql("USE local")` e manter nomes totalmente qualificados (`local.bronze.orders` e `local.silver.orders`) nas instruções DDL/DML para evitar ambiguidade com `spark_catalog`.
2. **Deduplicação em `staged_orders` antes do `MERGE INTO`**:
   - O `MERGE INTO` do SQL exige que a fonte não possua múltiplas linhas correspondendo à mesma linha de destino. Usar CTE/subquery com `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC, order_date DESC) = 1` garante 1 linha por `order_id` na fonte.
3. **Condição de atualização orientada por `_ingested_at`**:
   - `WHEN MATCHED AND source._ingested_at > target._ingested_at THEN UPDATE SET *` garante idempotência: reexecutar o script sem novos lotes na Bronze não sobrescreve registros com timestamps iguais ou mais antigos.
4. **Alinhamento de interpretador Python nos workers Spark**:
   - Definir `PYSPARK_PYTHON` e `PYSPARK_DRIVER_PYTHON` com `sys.executable` antes de inicializar a sessão garante que driver e executors usem o interpretador da `.venv`.

## Fluxo

```text
local.bronze.orders (5.004 linhas)
        |
        v
temp view staged_orders (ROW_NUMBER = 1 + COALESCE(order_status, 'LEGACY')) -> 5.002 linhas únicas
        |
        v
MERGE INTO local.silver.orders (PARTITIONED BY months(order_date))
        |
        v
Validações (COUNT = 5002, amostra, GROUP BY order_status, snapshots)
```

## Risks / Trade-offs

- **[Múltiplas linhas por `order_id` na origem causando erro no `MERGE INTO`]** → Mitigação: deduplicar previamente em `staged_orders` com `ROW_NUMBER() = 1`.
- **[Reexecução do script duplicando dados]** → Mitigação: `CREATE TABLE IF NOT EXISTS` combinado com `MERGE INTO` condicionado a `source._ingested_at > target._ingested_at` torna o pipeline idempotente.
