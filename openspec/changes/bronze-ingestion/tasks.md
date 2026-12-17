# Tarefas

- [x] Criar `src/01_ingest_bronze.py` usando `get_spark_session`.
- [x] Ler o CSV com cabeçalho, aplicar os casts explícitos e adicionar `_ingested_at`.
- [x] Criar `bronze.orders` como Iceberg com Hidden Partitioning `months(order_date)` e inserir via `writeTo(...).append()`.
- [x] Executar o script usando o interpretador da `.venv`.
- [x] Validar e exibir schema, contagem, primeiro snapshot e partições físicas.
- [x] Registrar este prompt e a resposta gerada em `docs/prompts/`.
