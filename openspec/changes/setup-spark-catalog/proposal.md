# Proposta: Configuração do catálogo Spark/Iceberg

## Objetivo

Preparar o ambiente local do lakehouse com PySpark 3.5.3, Iceberg 1.7.1 e um
catálogo Hadoop chamado `local`, garantindo os namespaces da arquitetura
Medalhão e uma sessão Spark reutilizável.

## Escopo

- Garantir o ambiente `.venv` com `pyspark==3.5.3`.
- Centralizar a configuração Spark/Iceberg em `src/spark_session.py`.
- Criar e validar `bronze`, `silver` e `gold` via SQL do Spark.
- Inspecionar o CSV disponível em `data/raw/` com inferência de schema.
- Documentar as regras permanentes em `openspec/config.yaml`.

## Fora de escopo

- Ingestão ou criação de tabelas Bronze.
- Transformações Silver ou agregações Gold.
- Manipulação manual do conteúdo de `warehouse_spark/`.
