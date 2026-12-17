# Etapa 4 — Renomeação da Tabela Silver para local.silver.orders

## PROMPT

Na branch atual (`feat/silver-merge`), renomeie a tabela da camada Silver de `local.silver.orders_clean` para `local.silver.orders`:

1. Atualize todas as referências de `silver.orders_clean` / `local.silver.orders_clean` para `silver.orders` / `local.silver.orders` em:
   - `src/03_silver_merge.py`
   - `notebooks/02_exploracao_silver.ipynb` (se já existir)
   - artefatos da change `openspec/changes/silver-merge/` (`proposal.md`, `design.md`, `tasks.md`).
2. Remova a tabela antiga `local.silver.orders_clean` (`DROP TABLE IF EXISTS local.silver.orders_clean PURGE`) e execute novamente `src/03_silver_merge.py` usando `.venv`.
3. Valide no terminal com `SHOW TABLES IN local.silver` (deve listar apenas `orders`) e `SELECT COUNT(*) FROM local.silver.orders` (deve retornar 5002).

## RESPOSTA GERADA PELA IA

Na branch `feat/silver-merge`, todas as referências à tabela da camada Silver foram atualizadas de `silver.orders_clean` / `local.silver.orders_clean` para `silver.orders` / `local.silver.orders`:

1. **Arquivos atualizados**:
   - `src/03_silver_merge.py`: constante `SILVER_TABLE = "local.silver.orders"` e docstrings.
   - `notebooks/02_exploracao_silver.ipynb`: consultas SQL (`silver.orders`, `silver.orders.snapshots`, `silver.orders.partitions`) e saídas exibidas nas células.
   - `openspec/changes/silver-merge/proposal.md`, `openspec/changes/silver-merge/design.md` e `openspec/changes/silver-merge/tasks.md`.

2. **Remoção da tabela antiga e recriação via Spark/Iceberg**:
   - Remoção executada exclusivamente via catálogo Iceberg usando `get_spark_session` e `.venv/bin/python` com `DROP TABLE IF EXISTS local.silver.orders_clean PURGE` (sem manipulação manual em `warehouse_spark/`).
   - Reexecução de `./.venv/bin/python src/03_silver_merge.py`, criando `local.silver.orders` particionada por `months(order_date)`, realizando o `MERGE INTO` a partir de `staged_orders` e validando schema, unicidade (`5002` registros e `5002` `order_id` distintos), amostra (`10001`, `10002`, `10003`, `99001`, `99002`), distribuição por `order_status` (`LEGACY = 4998`, `DELIVERED = 2`, `PROCESSING = 2`) e snapshot (`1960014495277637103`).

3. **Validação final no terminal**:

```text
+---------+---------+-----------+
|namespace|tableName|isTemporary|
+---------+---------+-----------+
|silver   |orders   |false      |
+---------+---------+-----------+

+--------+
|count(1)|
+--------+
|5002    |
+--------+
```

## MODELO UTILIZADO

Gemini 4 Carbon
