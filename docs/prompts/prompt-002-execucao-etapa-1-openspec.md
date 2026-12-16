# Etapa 1 — Execução da Etapa 1 pelo fluxo OpenSpec

## PROMPT

Execute a Etapa 1 usando o fluxo do OpenSpec:

1. Atualize `openspec/project.md` (ou `openspec/config.yaml`, conforme a estrutura gerada pelo `openspec init`) definindo as regras do projeto:
   - Stack: Python (`.venv`), PySpark 3.5.3, Apache Iceberg 1.7.1 (`org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1`).
   - Catálogo padrão: `local` (`org.apache.iceberg.spark.SparkCatalog`) do tipo `hadoop` apontando para o caminho absoluto de `warehouse_spark/`.
   - Arquitetura Medalhão: namespaces `bronze`, `silver` e `gold`.
   - Dados brutos em `data/raw/` e proibição de edição manual dentro de `warehouse_spark/`.

2. Crie a change `setup-spark-catalog` em `openspec/changes/setup-spark-catalog/` com `proposal.md`, `design.md` e `tasks.md`, e implemente todas as tarefas:
   - Crie/verifique o `.venv` e instale `pyspark==3.5.3`.
   - Crie `src/spark_session.py` com a função `get_spark_session(app_name: str = "LakehouseIceberg")`.
   - Crie e execute `src/00_setup_catalog.py` para criar os namespaces `bronze`, `silver` e `gold` (`CREATE NAMESPACE IF NOT EXISTS`) e validar com `SHOW NAMESPACES`.
   - Inspecione o arquivo CSV em `data/raw/` e imprima no terminal o nome do arquivo, as colunas, os tipos inferidos e as 5 primeiras linhas.

3. Salve este prompt em `docs/prompt/` seguindo a numeração do repositório e garanta que `.venv/` e `warehouse_spark/` estejam no `.gitignore`.

Me mostre a saída do terminal após executar `src/00_setup_catalog.py`.

@/Users/mac/www/lakehouse-iceberg/AGENTS.md

## RESPOSTA GERADA PELA IA

Foram criados os artefatos OpenSpec da change `setup-spark-catalog`, as regras do
catálogo e os scripts Spark/Iceberg. O ambiente `.venv` foi verificado e o PySpark
3.5.3 foi instalado pelo gerenciador de ambientes. A CLI `openspec` não estava
disponível no shell (`openspec: not found`), então os artefatos foram mantidos no
formato `spec-driven` da estrutura existente e as tarefas foram atualizadas
manualmente.

Saída do terminal após executar `./.venv/bin/python src/00_setup_catalog.py`:

```text
=== Criando namespaces ===
namespace garantido: bronze
namespace garantido: silver
namespace garantido: gold
=== SHOW NAMESPACES ===
+---------+
|namespace|
+---------+
|bronze   |
|silver   |
|gold     |
+---------+

Validação concluída: 3 namespaces disponíveis.
=== Inspeção CSV: ecommerce_sales_analytics_5000.csv ===
Arquivo: ecommerce_sales_analytics_5000.csv
Colunas: ['order_id', 'order_date', 'customer_id', 'product_category', 'region', 'quantity', 'unit_price', 'discount', 'payment_method', 'delivery_days', 'customer_rating', 'revenue']
Tipos inferidos:
root
 |-- order_id: integer (nullable = true)
 |-- order_date: string (nullable = true)
 |-- customer_id: integer (nullable = true)
 |-- product_category: string (nullable = true)
 |-- region: string (nullable = true)
 |-- quantity: integer (nullable = true)
 |-- unit_price: double (nullable = true)
 |-- discount: double (nullable = true)
 |-- payment_method: string (nullable = true)
 |-- delivery_days: integer (nullable = true)
 |-- customer_rating: double (nullable = true)
 |-- revenue: double (nullable = true)

5 primeiras linhas:
+--------+----------+-----------+----------------+------+--------+----------+--------+--------------+-------------+---------------+-------+
|order_id|order_date|customer_id|product_category|region|quantity|unit_price|discount|payment_method|delivery_days|customer_rating|revenue|
+--------+----------+-----------+----------------+------+--------+----------+--------+--------------+-------------+---------------+-------+
|10001   |1/1/2022  |1102       |Beauty          |South |7       |373.65    |0.28    |Wallet        |10           |4.7            |1883.2 |
|10002   |1/2/2022  |1435       |Clothing        |South |7       |47.74     |0.09    |Card          |6            |3.9            |304.1  |
|10003   |1/3/2022  |1860       |Beauty          |East  |3       |311.28    |0.31    |COD           |6            |2.5            |644.35 |
|10004   |1/4/2022  |1270       |Electronics     |West  |5       |524.47    |0.02    |Wallet        |6            |1.6            |2569.9 |
|10005   |1/5/2022  |1106       |Clothing        |West  |5       |139.87    |0.33    |Wallet        |4            |4.9            |468.56 |
+--------+----------+-----------+----------------+------+--------+----------+--------+--------------+-------------+---------------+-------+
only showing top 5 rows
```
