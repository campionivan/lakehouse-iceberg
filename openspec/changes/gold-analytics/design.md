# Design: Camada Gold e Agregações de Negócio (`gold-analytics`)

## Context

`local.silver.orders` contém 5.002 pedidos únicos, deduplicados por `order_id` e com `order_status` padronizado (`LEGACY`, `DELIVERED`, `PROCESSING`). Ver `proposal.md` para motivação. Todas as operações devem utilizar `get_spark_session` de `src/spark_session.py`, o interpretador Python de `.venv` e operações SQL/Iceberg sobre o catálogo `local`, sem qualquer manipulação direta em `warehouse_spark/`.

## Goals / Non-Goals

**Goals:**
- Garantir a existência do namespace `local.gold` no catálogo Iceberg `local`.
- Materializar `local.gold.sales_monthly_category` (`USING iceberg`) via `CREATE OR REPLACE TABLE ... AS SELECT` com granularidade `(year_month, product_category, region)` e métricas `total_orders`, `total_units`, `gross_revenue`, `avg_ticket`, `avg_customer_rating`, `avg_delivery_days` e `_updated_at`.
- Materializar `local.gold.sales_by_status` (`USING iceberg`) via `CREATE OR REPLACE TABLE ... AS SELECT` com granularidade `order_status` e métricas `total_orders`, `gross_revenue`, `avg_ticket` e `_updated_at`.
- Reconciliar `SUM(revenue)` de `local.silver.orders` contra `SUM(gross_revenue)` de ambas as tabelas Gold, validando que a diferença absoluta respeita a tolerância de arredondamento de centavos.
- Exibir no terminal contagens, rankings, tabela completa por status, reconciliação financeira e `SHOW TABLES IN local.gold`.

**Non-Goals:**
- Criação de pipelines incrementais parciais na camada Gold (o volume agregado é compacto e recomputado atomicamente via `CREATE OR REPLACE TABLE`).
- Alteração de dados ou schemas nas camadas Bronze e Silver.

## Decisions

1. **Idempotência transacional com `CREATE OR REPLACE TABLE ... USING iceberg AS SELECT`**:
   - Em vez de `DROP TABLE` seguido de `CREATE TABLE` (que deixaria uma janela sem tabela em caso de falha), o `CREATE OR REPLACE TABLE` do Iceberg substitui atomicamente o snapshot/metadado da tabela mantendo histórico transacional e garantindo reexecuções idempotentes.
2. **Padronização de nomenclatura de métricas entre as tabelas Gold**:
   - Utilizar `total_orders` (`COUNT(DISTINCT order_id)`), `gross_revenue` (`ROUND(SUM(revenue), 2)`), `avg_ticket` (`ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2)`) e `_updated_at` (`current_timestamp()`) tanto em `sales_monthly_category` quanto em `sales_by_status`, permitindo reconciliação uniforme de `SUM(gross_revenue)` nas duas tabelas.
3. **Qualificação explícita do catálogo `local` e alinhamento de Python nos workers**:
   - Configurar `PYSPARK_PYTHON` e `PYSPARK_DRIVER_PYTHON` com `sys.executable`, executar `spark.sql("USE local")` e manter nomes totalmente qualificados (`local.silver.orders`, `local.gold.sales_monthly_category`, `local.gold.sales_by_status`).
4. **Verificação de consistência com tolerância de centavos**:
   - Como `revenue` e `gross_revenue` são armazenados como `DOUBLE` com `ROUND(..., 2)` por grupo, compara-se `ROUND(SUM(revenue), 2)` da Silver com `ROUND(SUM(gross_revenue), 2)` de cada tabela Gold, verificando `abs(diff) <= 0.05` (tolerância de centavos para eventual acúmulo de arredondamento por grupo) e falhando explicitamente caso haja divergência.

## Fluxo

```text
local.silver.orders (5.002 pedidos únicos)
        |
        +---> CREATE OR REPLACE TABLE local.gold.sales_monthly_category USING iceberg AS SELECT ...
        |       (year_month, product_category, region + métricas + _updated_at)
        |
        +---> CREATE OR REPLACE TABLE local.gold.sales_by_status USING iceberg AS SELECT ...
                (order_status + total_orders, gross_revenue, avg_ticket + _updated_at)
        |
        v
Validações (contagem + top 10 gross_revenue, sales_by_status completo, reconciliação Silver vs Gold, SHOW TABLES IN local.gold)
```

## Risks / Trade-offs

- **[Ruído de ponto flutuante IEEE-754 em somas de `DOUBLE`]** → Mitigação: aplicar `ROUND(..., 2)` nas métricas monetárias e na comparação agregada final, validando a diferença absoluta dentro da margem de centavos.
- **[Divergência de interpretador Python entre driver e executors]** → Mitigação: exportar `PYSPARK_PYTHON` e `PYSPARK_DRIVER_PYTHON` apontando para `sys.executable` (`.venv/bin/python`).
