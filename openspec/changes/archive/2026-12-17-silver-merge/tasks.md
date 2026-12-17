# Tasks

## 1. Planejamento OpenSpec

- [x] 1.1 Criar `openspec/changes/silver-merge/` com `proposal.md`, `design.md` e `tasks.md` e verificar o status da change com `openspec status --change silver-merge`.

## 2. Implementação e Execução da Camada Silver

- [x] 2.1 Criar `src/03_silver_merge.py` usando `get_spark_session` de `src/spark_session.py`, criando `local.silver.orders` particionada por `months(order_date)`, a temp view `staged_orders` deduplicada com `COALESCE(order_status, 'LEGACY')` e o `MERGE INTO` transacional.
- [x] 2.2 Adicionar validações no script para imprimir contagem total (`5002`), amostra de `order_id IN (10001, 10002, 10003, 99001, 99002)`, distribuição por `order_status` e histórico de snapshots de `local.silver.orders`.
- [x] 2.3 Executar `src/03_silver_merge.py` com o interpretador `.venv/bin/python` e validar todas as saídas no terminal.

## 3. Governança

- [x] 3.1 Registrar o prompt e a resposta gerada em `docs/prompts/prompt-005-silver-merge.md` (incluindo o modelo utilizado) e verificar que todas as tarefas da change estão marcadas como concluídas.
