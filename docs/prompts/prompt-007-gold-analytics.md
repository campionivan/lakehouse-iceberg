# Etapa 5 — Camada Gold e Agregações de Negócio

## PROMPT

Arquive a change `silver-merge` no OpenSpec e crie a branch `feat/gold-analytics` a partir da `main`.

Em seguida, crie e execute a change `gold-analytics` no OpenSpec para implementar a Etapa 5 (Camada Gold e Agregações de Negócio):

1. Crie `openspec/changes/gold-analytics/` com `proposal.md`, `design.md` e `tasks.md`.
2. Crie e execute o script `src/04_gold_analytics.py` usando `get_spark_session` de `src/spark_session.py` (qualificando com `local.` ou usando `spark.sql("USE local")`):
   - Crie a tabela Iceberg `local.gold.sales_monthly_category` (`USING iceberg`) a partir de `local.silver.orders` com agregações mensais por categoria e região:
     - `year_month` (`DATE_FORMAT(order_date, 'yyyy-MM')`)
     - `product_category`
     - `region`
     - `total_orders` (`COUNT(DISTINCT order_id)`)
     - `total_units` (`SUM(quantity)`)
     - `gross_revenue` (`ROUND(SUM(revenue), 2)`)
     - `avg_ticket` (`ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2)`)
     - `avg_customer_rating` (`ROUND(AVG(customer_rating), 2)`)
     - `avg_delivery_days` (`ROUND(AVG(delivery_days), 2)`)
     - `_updated_at` (`current_timestamp()`)
   - Crie também a tabela Iceberg `local.gold.sales_by_status` (`USING iceberg`) resumindo o total de pedidos, receita total e ticket médio por `order_status` a partir de `local.silver.orders`.
   - Use `CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...` para garantir idempotência nas execuções.
3. Valide e imprima no terminal:
   - A contagem de linhas de `local.gold.sales_monthly_category` e as 10 linhas com maior `gross_revenue`.
   - Todos os registros de `local.gold.sales_by_status`.
   - Uma verificação de consistência comparando a soma de `revenue` da `local.silver.orders` com a soma de `gross_revenue` das tabelas da `gold` (os totais devem bater, considerando arredondamento de centavos).
   - O resumo de `SHOW TABLES IN local.gold`.
4. Salve este prompt em `docs/prompt/` seguindo a numeração do repositório e marque as tarefas da change como concluídas.

Execute o script usando `.venv` e me mostre a saída do terminal.

## RESPOSTA GERADA PELA IA

A change `silver-merge` foi arquivada no OpenSpec em `openspec/changes/archive/2026-12-17-silver-merge/` e a branch `feat/gold-analytics` foi criada a partir da `main`.

Em seguida, a change `gold-analytics` foi criada via OpenSpec em `openspec/changes/gold-analytics/` com `.openspec.yaml` (`skip_specs: true`, seguindo o padrão das etapas anteriores), `proposal.md`, `design.md` e `tasks.md`.

O script `src/04_gold_analytics.py` foi implementado utilizando `get_spark_session` de `src/spark_session.py`, alinhando `PYSPARK_PYTHON` e `PYSPARK_DRIVER_PYTHON` para `sys.executable` (`.venv/bin/python`), executando `USE local` e mantendo qualificação explícita do catálogo `local`:

- **Idempotência transacional**: uso de `CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...` para substituir atomicamente os snapshots das tabelas analíticas em `local.gold`, sem manipulação manual em `warehouse_spark/`.
- **`local.gold.sales_monthly_category`**: agregação mensal por `(year_month, product_category, region)` a partir de `local.silver.orders` com `total_orders`, `total_units`, `gross_revenue`, `avg_ticket`, `avg_customer_rating`, `avg_delivery_days` e `_updated_at`.
- **`local.gold.sales_by_status`**: agregação por `order_status` com nomenclatura padronizada (`total_orders`, `gross_revenue`, `avg_ticket` e `_updated_at`).
- **Validação e reconciliação financeira**: checagem de schemas, ausência de nulos/contagens inválidas, listagem das 10 maiores linhas por `gross_revenue`, listagem integral de `sales_by_status`, reconciliação de `total_orders` (`5002`) e `SUM(revenue)` vs `SUM(gross_revenue)` (`5110891.64` nas três tabelas, diferença `0.0`, validada com tolerância de centavos de `0.05`) e listagem de `SHOW TABLES IN local.gold`.

Saída validada com `./.venv/bin/python src/04_gold_analytics.py`:

```text
=== SCHEMA DE local.gold.sales_monthly_category ===
+-------------------+---------+-------+
|col_name           |data_type|comment|
+-------------------+---------+-------+
|year_month         |string   |NULL   |
|product_category   |string   |NULL   |
|region             |string   |NULL   |
|total_orders       |bigint   |NULL   |
|total_units        |bigint   |NULL   |
|gross_revenue      |double   |NULL   |
|avg_ticket         |double   |NULL   |
|avg_customer_rating|double   |NULL   |
|avg_delivery_days  |double   |NULL   |
|_updated_at        |timestamp|NULL   |
+-------------------+---------+-------+

=== SCHEMA DE local.gold.sales_by_status ===
+-------------+---------+-------+
|col_name     |data_type|comment|
+-------------+---------+-------+
|order_status |string   |NULL   |
|total_orders |bigint   |NULL   |
|gross_revenue|double   |NULL   |
|avg_ticket   |double   |NULL   |
|_updated_at  |timestamp|NULL   |
+-------------+---------+-------+

=== CONTAGEM DE LINHAS DE local.gold.sales_monthly_category: 2176 ===
=== TOP 10 MAIOR GROSS_REVENUE EM local.gold.sales_monthly_category ===
+----------+----------------+------+------------+-----------+-------------+----------+-------------------+-----------------+--------------------------+
|year_month|product_category|region|total_orders|total_units|gross_revenue|avg_ticket|avg_customer_rating|avg_delivery_days|_updated_at               |
+----------+----------------+------+------------+-----------+-------------+----------+-------------------+-----------------+--------------------------+
|2033-06   |Electronics     |South |7           |35         |13308.52     |1901.22   |2.49               |6.29             |2026-12-17 09:16:12.957385|
|2035-03   |Clothing        |East  |8           |40         |11843.63     |1480.45   |2.76               |3.63             |2026-12-17 09:16:12.957385|
|2024-08   |Electronics     |East  |7           |30         |10919.64     |1559.95   |2.81               |7.71             |2026-12-17 09:16:12.957385|
|2022-04   |Electronics     |North |9           |40         |10476.06     |1164.01   |2.51               |5.89             |2026-12-17 09:16:12.957385|
|2030-06   |Home            |East  |4           |21         |10215.85     |2553.96   |2.82               |5.75             |2026-12-17 09:16:12.957385|
|2028-05   |Electronics     |West  |8           |40         |10186.59     |1273.32   |2.59               |5.38             |2026-12-17 09:16:12.957385|
|2028-10   |Clothing        |West  |6           |25         |9995.24      |1665.87   |3.63               |6.83             |2026-12-17 09:16:12.957385|
|2030-07   |Clothing        |North |4           |25         |9894.11      |2473.53   |2.93               |5.0              |2026-12-17 09:16:12.957385|
|2032-11   |Electronics     |South |6           |32         |9845.86      |1640.98   |3.35               |4.67             |2026-12-17 09:16:12.957385|
|2030-11   |Electronics     |South |5           |27         |9783.86      |1956.77   |2.46               |6.6              |2026-12-17 09:16:12.957385|
+----------+----------------+------+------------+-----------+-------------+----------+-------------------+-----------------+--------------------------+

=== TODOS OS REGISTROS DE local.gold.sales_by_status ===
+------------+------------+-------------+----------+--------------------------+
|order_status|total_orders|gross_revenue|avg_ticket|_updated_at               |
+------------+------------+-------------+----------+--------------------------+
|LEGACY      |4998        |5107588.44   |1021.93   |2026-12-17 09:16:16.314223|
|DELIVERED   |2           |2187.3       |1093.65   |2026-12-17 09:16:16.314223|
|PROCESSING  |2           |1115.9       |557.95    |2026-12-17 09:16:16.314223|
+------------+------------+-------------+----------+--------------------------+

=== VERIFICAÇÃO DE CONSISTÊNCIA (SILVER vs GOLD) ===
+---------------------------------+------------+-------------+--------------+
|table_name                       |total_orders|total_revenue|diff_vs_silver|
+---------------------------------+------------+-------------+--------------+
|local.silver.orders              |5002        |5110891.64   |0.0           |
|local.gold.sales_monthly_category|5002        |5110891.64   |0.0           |
|local.gold.sales_by_status       |5002        |5110891.64   |0.0           |
+---------------------------------+------------+-------------+--------------+

=== SHOW TABLES IN local.gold ===
+---------+----------------------+-----------+
|namespace|tableName             |isTemporary|
+---------+----------------------+-----------+
|gold     |sales_monthly_category|false      |
|gold     |sales_by_status       |false      |
+---------+----------------------+-----------+
```

## MODELO UTILIZADO

Gemini 4 Carbon
