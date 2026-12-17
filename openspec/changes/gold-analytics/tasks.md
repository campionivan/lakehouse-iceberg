# Tasks

## 1. Planejamento OpenSpec

- [x] 1.1 Criar `openspec/changes/gold-analytics/` com `proposal.md`, `design.md` e `tasks.md` e verificar o status da change com `openspec status --change gold-analytics`.

## 2. Implementação e Execução da Camada Gold

- [x] 2.1 Criar `src/04_gold_analytics.py` usando `get_spark_session` de `src/spark_session.py`, criando de forma idempotente (`CREATE OR REPLACE TABLE ... USING iceberg AS SELECT`) as tabelas `local.gold.sales_monthly_category` e `local.gold.sales_by_status` a partir de `local.silver.orders`.
- [x] 2.2 Implementar validações em `src/04_gold_analytics.py` para imprimir schema, contagem total e top 10 por `gross_revenue` de `local.gold.sales_monthly_category`, todos os registros de `local.gold.sales_by_status`, verificação de consistência financeira entre `local.silver.orders` e as tabelas da `gold` (considerando arredondamento de centavos) e `SHOW TABLES IN local.gold`.
- [x] 2.3 Executar `src/04_gold_analytics.py` com o interpretador `.venv/bin/python` e validar todas as saídas no terminal.

## 3. Governança

- [x] 3.1 Registrar o prompt e a resposta gerada em `docs/prompts/prompt-007-gold-analytics.md` (incluindo o modelo utilizado) e verificar que todas as tarefas da change estão marcadas como concluídas.
