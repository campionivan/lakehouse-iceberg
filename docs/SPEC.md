# SPEC — Implementação do lakehouse

## Fluxo de processamento

1. **Bronze**: ler `data/raw/` com Spark, preservar as colunas de origem e gravar tabelas Iceberg no catálogo Hadoop local.
2. **Silver**: ler Bronze, tipar e normalizar o schema, tratar nulos, deduplicar pela chave de negócio e publicar dados conformados.
3. **Gold**: ler Silver e materializar fatos e agregações analíticas por período, produto e dimensões disponíveis.

Toda sessão deve ser criada por `get_spark_session` em `src/spark_session.py`, usando PySpark `3.5.3` e Iceberg `1.7.1`. Os scripts devem ser executados com `.venv`.

## Catálogo e particionamento

Usar catálogo Hadoop local com warehouse `warehouse_spark`. O particionamento deve usar **Hidden Partitioning** do Iceberg: declarar transformações de particionamento, como `days(data_venda)` ou `months(data_venda)`, sem exigir que a coluna transformada exista no schema lógico nem que o consumidor escreva filtros técnicos de partição.

## Upserts ACID

Aplicar `MERGE INTO` nas tabelas Iceberg quando a carga for incremental. A cláusula deve casar pela chave de negócio, atualizar registros existentes quando a origem for mais recente e inserir registros novos. Não implementar upsert editando arquivos Parquet ou metadados do warehouse.

## Time Travel

Usar snapshots do Iceberg para consultar versões históricas, por exemplo com `VERSION AS OF` ou `TIMESTAMP AS OF`, conforme a sintaxe suportada pelo ambiente Spark/Iceberg. Registrar o snapshot utilizado em auditorias e validações de reprocessamento.

## Manutenção

- `rewrite_data_files`: compactar arquivos pequenos e melhorar a leitura das tabelas.
- `expire_snapshots`: remover snapshots antigos conforme a política de retenção, preservando o período necessário para auditoria e recuperação.

As rotinas devem ser executadas por SQL/API Spark/Iceberg e nunca por manipulação direta de `warehouse_spark/`.
