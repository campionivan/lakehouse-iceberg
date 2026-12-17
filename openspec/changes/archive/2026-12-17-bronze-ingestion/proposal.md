# Proposta: Ingestão na Camada Bronze

## Objetivo

Ingerir fielmente o CSV de vendas em uma tabela Iceberg `bronze.orders`, preservando o conteúdo de origem com tipos explícitos e metadado de auditoria.

## Escopo

- Ler `data/raw/ecommerce_sales_analytics_5000.csv` com cabeçalho.
- Aplicar o schema definido para as 12 colunas de origem.
- Adicionar `_ingested_at` como timestamp de ingestão.
- Criar `bronze.orders` no catálogo Hadoop local com Hidden Partitioning por mês de `order_date`.
- Inserir via `writeTo(...).append()` e validar schema, cardinalidade, snapshot e partições.

## Fora de escopo

- Deduplicação ou conformação Silver.
- Agregações Gold.
- Manipulação direta dos arquivos em `warehouse_spark/`.
