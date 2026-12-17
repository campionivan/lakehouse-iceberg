# Proposta: Camada Gold e Agregações de Negócio (`gold-analytics`)

## Why

Com a tabela `local.silver.orders` deduplicada, validada e com status de pedidos padronizados (5.002 registros únicos), precisamos materializar a camada Gold (`local.gold`) com tabelas analíticas prontas para consumo de negócio e ferramentas de BI, evitando recomputação recorrente de métricas mensais, regionais e operacionais sobre dados granulares.

## What Changes

- Criação do script `src/04_gold_analytics.py` utilizando `get_spark_session` de `src/spark_session.py` e catálogo qualificado `local`.
- Criação idempotente (`CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...`) da tabela analítica `local.gold.sales_monthly_category` a partir de `local.silver.orders`, agregando mensalmente por `year_month` (`DATE_FORMAT(order_date, 'yyyy-MM')`), `product_category` e `region` as métricas `total_orders`, `total_units`, `gross_revenue`, `avg_ticket`, `avg_customer_rating`, `avg_delivery_days` e `_updated_at` (`current_timestamp()`).
- Criação idempotente (`CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...`) da tabela analítica `local.gold.sales_by_status` a partir de `local.silver.orders`, resumindo o total de pedidos (`total_orders`), receita total (`gross_revenue`) e ticket médio (`avg_ticket`) por `order_status` (com `_updated_at`).
- Validação em terminal exibindo:
  - Contagem total de linhas de `local.gold.sales_monthly_category` e top 10 linhas com maior `gross_revenue`.
  - Todos os registros de `local.gold.sales_by_status`.
  - Verificação de consistência reconciliando `SUM(revenue)` de `local.silver.orders` com `SUM(gross_revenue)` de `local.gold.sales_monthly_category` e `local.gold.sales_by_status` (considerando tolerância de arredondamento de centavos).
  - Resumo de `SHOW TABLES IN local.gold`.
- Registro de governança do prompt em `docs/prompts/prompt-007-gold-analytics.md`.

## Capabilities

### New Capabilities

Nenhuma spec formal em `openspec/specs/` (`skip_specs: true`, seguindo o padrão das etapas anteriores do repositório).

### Modified Capabilities

Nenhuma.

## Impact

- Novo script `src/04_gold_analytics.py`.
- Novas tabelas Iceberg `local.gold.sales_monthly_category` e `local.gold.sales_by_status` gerenciadas exclusivamente via Spark/Iceberg no warehouse `warehouse_spark/`.
- Novo registro de prompt `docs/prompts/prompt-007-gold-analytics.md`.
