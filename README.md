<div align="center">

# 🧊 Lakehouse Apache Iceberg — Medallion Architecture Lab

**[🇧🇷 Português](#portugues) | [🇺🇸 English](#english)**

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.7.1-00A3E0?logo=apache&logoColor=white)
![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-2EA44F)

</div>

---

<a id="portugues"></a>

# 🇧🇷 Português

Manual completo de estudos práticos e projeto de portfólio demonstrando a construção de um **Data Lakehouse transacional** ponta a ponta com **PySpark 3.5.3** e **Apache Iceberg 1.7.1**, organizado na **Arquitetura Medalhão (`Bronze` -> `Silver` -> `Gold`)** e governado por especificações (**OpenSpec**) e registro auditável de prompts.

### Sumário

1. [Por que o Apache Iceberg existe? (O Problema)](#1-por-que-o-apache-iceberg-existe-o-problema)
2. [Conceitos-Chave (por baixo dos panos)](#2-conceitos-chave-por-baixo-dos-panos)
3. [Arquitetura do Projeto](#3-arquitetura-do-projeto)
4. [O que foi construído (Etapas 1 a 5)](#4-o-que-foi-construído-etapas-1-a-5)
5. [Stack Tecnológica & Estrutura de Pastas](#5-stack-tecnológica--estrutura-de-pastas)
6. [Como Clonar e Executar do Zero](#6-como-clonar-e-executar-do-zero)
7. [Como Auditar nos Notebooks](#7-como-auditar-nos-notebooks)
8. [Evolução do Projeto (Próximas Features Recomendadas)](#8-evolução-do-projeto-próximas-features-recomendadas)
9. [Como Levar para a Nuvem](#9-como-levar-para-a-nuvem)
10. [Referências e Leituras Recomendadas](#10-referências-e-leituras-recomendadas)

---

## 1. Por que o Apache Iceberg existe? (O Problema)

Data Lakes tradicionais (baseados apenas em diretórios de arquivos Parquet/ORC/CSV com Hive Metastore) escalavam armazenamento a baixo custo, mas sofriam com fragilidades graves de consistência, governança e performance:

| Problema no Data Lake Tradicional (Hive / Parquet puro) | Solução do Apache Iceberg |
| :--- | :--- |
| **Falta de transações ACID:** falhas no meio de um job deixam arquivos parciais ou corrompidos visíveis para leitores concorrentes. | **Commits atômicos e isolamento de snapshot:** leitores só enxergam dados após a troca atômica do ponteiro para o novo `metadata.json`. |
| **Sem `UPDATE` / `DELETE` / `MERGE` confiável:** atualizar 1 linha exige reescrever partições inteiras manualmente, com alto risco de erro. | **DML transacional completo (`MERGE INTO`, `UPDATE`, `DELETE`):** suporte nativo via *Copy-on-Write* (CoW) ou *Merge-on-Read* (MoR). |
| **Schema Evolution perigosa:** renomear, reordenar ou recriar colunas quebra leituras por nome/posição ou ressuscita dados antigos ("colunas zumbis"). | **Evolução segura baseada em Field IDs:** cada coluna recebe um ID inteiro único e imutável; adicionar, renomear ou mover colunas é uma operação apenas de metadados, sem reescrever Parquet. |
| **Particionamento rígido (Hive-style):** exige colunas físicas extras (`year=2026/month=12`), acopla queries ao layout físico e impede mudar a granularidade sem recriar toda a tabela. | **Hidden Partitioning & Partition Evolution:** transformações como `months(order_date)` ficam nos metadados; o usuário filtra apenas `WHERE order_date >= ...` e o plano de partição pode evoluir sem reescrever o passado. |
| **Sem histórico nem auditoria:** sobrescrever dados apaga o estado anterior, impossibilitando reproduzir relatórios passados ou reverter erros rapidamente. | **Time Travel & Rollback:** cada mutação cria um `snapshot_id` imutável consultável com `VERSION AS OF` / `TIMESTAMP AS OF`, permitindo auditoria e rollback instantâneo. |
| **Gargalo de `LIST` no Object Storage:** o motor precisa listar milhares de diretórios e arquivos no S3/GCS/ADLS antes de planejar a query. | **Planejamento orientado a Manifests (O(1) no catálogo):** os *Manifest Files* já indexam os caminhos exatos dos arquivos Parquet e estatísticas (`min`/`max`, contagens de nulos) por coluna para *Data Skipping*. |

---

## 2. Conceitos-Chave (por baixo dos panos)

### Hierarquia de Metadados do Iceberg

Diferente do modelo Hive (onde "o diretório é a tabela"), no Apache Iceberg **os metadados definem a tabela**. Toda leitura ou escrita percorre uma árvore imutável de ponteiros:

```text
[ Iceberg Catalog (local) ]
         │
         │  Ponteiro atômico para a versão atual da tabela
         ▼
[ Table Metadata File (v1.metadata.json, v2.metadata.json, ...) ]
  • Schema atual e histórico de schemas (Field IDs)
  • Partition Spec (ex.: months(order_date))
  • Lista de todos os Snapshots + current-snapshot-id
         │
         ▼
[ Manifest List (snap-<snapshot_id>.avro) ]
  • Representa UM Snapshot específico no tempo
  • Lista os Manifest Files que compõem aquele snapshot
  • Guarda limites (min/max) das chaves de partição para pruning rápido
         │
         ├──► [ Manifest File A (*.avro) ] ──► Estatísticas por coluna (row_count, null_count, lower/upper bounds)
         │             ├──► data/order_date_month=2022-01/part-00001.parquet
         │             └──► data/order_date_month=2022-02/part-00002.parquet
         │
         └──► [ Manifest File B (*.avro) ] ──► Criado em novo append / merge
                       └──► data/order_date_month=2026-12/part-00003.parquet
```

### Field IDs, Hidden Partitioning e Time Travel

- **Field IDs:** cada coluna criada no Iceberg recebe um identificador numérico único (`1: order_id`, `2: order_date`, ..., `14: order_status`). Quando executamos `ALTER TABLE local.bronze.orders ADD COLUMN order_status STRING`, os arquivos Parquet antigos não são tocados: ao lê-los no schema novo, o Iceberg verifica que o Field ID `14` não existe naqueles arquivos e projeta `NULL` automaticamente em tempo de leitura.
- **Hidden Partitioning:** ao definir `PARTITIONED BY (months(order_date))`, o Iceberg calcula internamente o índice mensal a partir da coluna `order_date` (`DATE`). Não há necessidade de criar colunas artificiais como `ano_mes`, evitando erros de filtro por parte dos analistas.
- **Time Travel:** como arquivos Parquet e manifests anteriores são preservados até uma rotina explícita de expiração, podemos consultar qualquer snapshot passado com `SELECT * FROM local.bronze.orders VERSION AS OF <snapshot_id>`.

### Tabelas Virtuais de Metadados (Metadata Tables)

O Iceberg expõe seus próprios arquivos internos como tabelas relacionais consultáveis via Spark SQL:

| Tabela Virtual | Exemplo de Consulta SQL | O que ela revela |
| :--- | :--- | :--- |
| **`.snapshots`** | `SELECT * FROM local.bronze.orders.snapshots` | Histórico completo de commits (`committed_at`, `snapshot_id`, `operation`, métricas em `summary`). |
| **`.partitions`** | `SELECT * FROM local.bronze.orders.partitions` | Distribuição física por partição oculta (`partition`, `record_count`, `file_count`). |
| **`.files`** | `SELECT * FROM local.bronze.orders.files` | Inventário de arquivos Parquet ativos no snapshot atual (`file_path`, `record_count`, `file_size_in_bytes`, estatísticas). |

---

## 3. Arquitetura do Projeto

O pipeline implementa a **Arquitetura Medalhão** inteiramente sobre tabelas Apache Iceberg gerenciadas pelo catálogo `local` (`HadoopCatalog` em `warehouse_spark/`), sem atalhos de leitura/escrita direta no filesystem do warehouse:

```text
+---------------------------------------------------+
|                    FONTE RAW                      |
|  data/raw/ecommerce_sales_analytics_5000.csv      |
|  • 5.000 linhas | 12 colunas | datas M/d/yyyy     |
+-------------------------+-------------------------+
                          │
                          │  src/01_ingest_bronze.py
                          │  Cast explícito + _ingested_at
                          │  PARTITIONED BY (months(order_date))
                          ▼
+---------------------------------------------------+
|               CAMADA BRONZE (Iceberg)             |
|               local.bronze.orders                 |
|  • Snapshot 1 (Lote 1): 5.000 linhas (165 meses)  |
|                         │                         |
|  src/02_schema_evolution_timetravel.py            |
|  • ALTER TABLE ADD COLUMN order_status STRING     |
|  • Append Lote 2 (+4 linhas) -> Total: 5.004      |
|    - 10001, 10002 reenviados como DELIVERED       |
|    - 99001, 99002 novos pedidos como PROCESSING   |
|    - Histórico (ex.: 10003) permanece NULL        |
|  • Time Travel valida 5.000 linhas no Snapshot 1  |
+-------------------------+-------------------------+
                          │
                          │  src/03_silver_merge.py
                          │  ROW_NUMBER() por order_id (_ingested_at DESC)
                          │  COALESCE(order_status, 'LEGACY')
                          │  MERGE INTO transacional (Upsert)
                          ▼
+---------------------------------------------------+
|               CAMADA SILVER (Iceberg)             |
|               local.silver.orders                 |
|  • 5.002 pedidos únicos deduplicados e validados  |
|  • 0 nulos | 4.998 LEGACY | 2 DELIVERED           |
|            | 2 PROCESSING                         |
|  • Receita líquida reconciliada: $5.110.891,64    |
+------------+-------------------------+------------+
             │                         │
             │ src/04_gold_analytics.py│ CREATE OR REPLACE TABLE ... AS SELECT
             ▼                         ▼
+--------------------------+  +--------------------------+
|   CAMADA GOLD (Iceberg)  |  |   CAMADA GOLD (Iceberg)  |
|    local.gold.           |  |    local.gold.           |
|  sales_monthly_category  |  |     sales_by_status      |
| • 2.176 linhas           |  | • 3 linhas               |
| • Mês x Categoria x Reg. |  | • KPIs por order_status  |
| • Soma: $5.110.891,64    |  | • Soma: $5.110.891,64    |
| • diff_vs_silver = 0.0   |  | • diff_vs_silver = 0.0   |
+--------------------------+  +--------------------------+
```

---

## 4. O que foi construído (Etapas 1 a 5)

| Etapa | Script Principal | Conceitos Praticados | Resultados Validados |
| :---: | :--- | :--- | :--- |
| **1** | `src/00_setup_catalog.py` | Configuração centralizada da `SparkSession` (`src/spark_session.py`), extensões Iceberg, `HadoopCatalog` (`local`), DDL de namespaces e inspeção da fonte bruta. | Namespaces `local.bronze`, `local.silver` e `local.gold` criados e validados; schema inferido do CSV bruto inspecionado (5.000 registros, 12 colunas). |
| **2** | `src/01_ingest_bronze.py` | Ingestão Bronze com tipagem explícita (`to_date` com máscara `M/d/yyyy`), metadado de auditoria `_ingested_at`, *Hidden Partitioning* (`months(order_date)`) e inspeção de `.snapshots` e `.partitions`. | Tabela `local.bronze.orders` populada com **5.000 registros iniciais** distribuídos automaticamente em **165 partições mensais** (`165` arquivos Parquet). |
| **3** | `src/02_schema_evolution_timetravel.py` | *Schema Evolution* online (`ALTER TABLE ... ADD COLUMN order_status STRING`), ingestão incremental (Lote 2) e auditoria temporal via *Time Travel* (`VERSION AS OF`). | Coluna `order_status` adicionada sem reescrita física; Lote 2 (+4 linhas) eleva a Bronze para **5.004 registros** (`10003` e demais históricos como `NULL`, `10001`/`10002` como `DELIVERED`, `99001`/`99002` como `PROCESSING`); *Time Travel* no snapshot inicial confirma exatamente **5.000 linhas**. |
| **4** | `src/03_silver_merge.py` | Deduplicação determinística com Window Function (`ROW_NUMBER`), padronização de nulos (`COALESCE`), upsert transacional idempotente (`MERGE INTO`) e validação de qualidade. | Tabela `local.silver.orders` com **5.002 pedidos únicos** (`0` duplicatas, `0` nulos): **`4.998 LEGACY`**, **`2 DELIVERED`** (`10001`, `10002`) e **`2 PROCESSING`** (`99001`, `99002`). |
| **5** | `src/04_gold_analytics.py` | Modelagem analítica agregada, substituição atômica idempotente (`CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...`) e reconciliação financeira entre camadas. | `local.gold.sales_monthly_category` (**2.176 linhas**) e `local.gold.sales_by_status` (**3 linhas**), ambas totalizando **5.002 pedidos** e reconciliando exatamente **`$5.110.891,64`** (`diff_vs_silver = 0.0`). |

> **Nota técnica importante sobre o `MERGE INTO` na Etapa 4:** na especificação do Apache Iceberg 1.7.1 (`DataOperations`), a coluna `operation` da tabela virtual `.snapshots` registra a primitiva física do commit (`append`, `overwrite`, `replace` ou `delete`). Na **primeira carga** de `local.silver.orders`, como a tabela-alvo está vazia e nenhuma linha existente precisa ser reescrita ou removida (apenas a cláusula `WHEN NOT MATCHED THEN INSERT *` produz arquivos novos), o otimizador do Iceberg converte o commit físico do `MERGE INTO` em `operation = append` (`5.002` registros em `165` partições). Em cargas subsequentes que atualizam registros já existentes via *Copy-on-Write*, o snapshot passa a registrar `operation = overwrite`.

---

## 5. Stack Tecnológica & Estrutura de Pastas

### Stack Tecnológica

- **Linguagem:** Python `3.12` (isolado em ambiente virtual `.venv`)
- **Motor de Processamento:** PySpark `3.5.3`
- **Table Format:** Apache Iceberg `1.7.1` (`org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1`)
- **Runtime JVM:** Java `17` (OpenJDK 17)
- **Catálogo Iceberg:** `HadoopCatalog` local (`spark.sql.catalog.local`, warehouse em `warehouse_spark/`)
- **Exploração Interativa:** JupyterLab / Jupyter Notebooks (`ipykernel`)
- **Governança de Engenharia & IA:** OpenSpec (`openspec/`) + Governança de Agentes e Prompts (`AGENTS.md` e `docs/prompts/`)

### Estrutura de Pastas do Repositório

```text
lakehouse-iceberg/
├── AGENTS.md                                          # Regras arquiteturais e de governança para agentes de IA
├── README.md                                          # Manual de estudos e documentação bilíngue (PT-BR / EN)
├── .gitignore                                         # Ignora .venv/, warehouse_spark/, .vscode/ e .DS_Store
├── data/
│   └── raw/
│       └── ecommerce_sales_analytics_5000.csv         # Dataset bruto de vendas e-commerce (5.000 linhas)
├── src/
│   ├── spark_session.py                               # Factory centralizada da SparkSession + Iceberg 1.7.1
│   ├── 00_setup_catalog.py                            # Etapa 1: Criação dos namespaces e inspeção do CSV bruto
│   ├── 01_ingest_bronze.py                            # Etapa 2: Ingestão Bronze com Hidden Partitioning mensal
│   ├── 02_schema_evolution_timetravel.py              # Etapa 3: Schema Evolution, Lote 2 e Time Travel
│   ├── 03_silver_merge.py                             # Etapa 4: Deduplicação, tratamento de nulos e MERGE INTO
│   └── 04_gold_analytics.py                           # Etapa 5: Agregações analíticas Gold e reconciliação
├── notebooks/
│   ├── 01_exploracao_bronze.ipynb                     # Auditoria interativa da camada Bronze e metadados Iceberg
│   ├── 02_exploracao_silver.ipynb                     # Auditoria de deduplicação Bronze vs. Silver e snapshots
│   └── 03_exploracao_gold.ipynb                       # Auditoria de KPIs de negócio e reconciliação Silver vs. Gold
├── openspec/
│   ├── config.yaml                                    # Configuração do fluxo spec-driven OpenSpec
│   ├── specs/                                         # Diretório base de especificações do projeto
│   └── changes/
│       ├── gold-analytics/                            # Artefatos da Etapa 5 (proposal.md, design.md, tasks.md)
│       └── archive/                                   # Histórico arquivado das mudanças concluídas
│           ├── 2026-12-16-setup-spark-catalog/
│           ├── 2026-12-17-bronze-ingestion/
│           ├── 2026-12-17-schema-evolution-timetravel/
│           └── 2026-12-17-silver-merge/
├── docs/
│   └── prompts/                                       # Registro auditável de todos os prompts e respostas
│       ├── prompt-001-setup-do-ambiente-e-catalogo.md
│       ├── prompt-002-execucao-etapa-1-openspec.md
│       ├── prompt-003-ingestao-na-camada-bronze.md
│       ├── prompt-004-schema-evolution-timetravel.md
│       ├── prompt-005-silver-merge.md
│       ├── prompt-006-renomeacao-silver-orders.md
│       ├── prompt-007-gold-analytics.md
│       ├── prompt-008-documentacao-readme-bilingue.md
│       └── prompt-009-inclusao-magalu-cloud-readme.md
└── warehouse_spark/                                   # [Gerado em runtime / gitignored] Dados Parquet + metadados Iceberg
```

---

## 6. Como Clonar e Executar do Zero

### Pré-requisitos

1. **Java 17** instalado e configurado no `PATH` (ex.: `brew install openjdk@17` no macOS ou `sudo apt install openjdk-17-jdk` no Ubuntu/Debian). Verifique com `java -version`.
2. **Python 3.12** instalado.
3. **Conexão com a internet na primeira execução** para que o Spark baixe automaticamente o JAR `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1` do Maven Central para o cache local (`~/.ivy2`).

### Passo 1 — Clonar o repositório e criar o ambiente `.venv`

```bash
git clone <URL_DO_REPOSITORIO> lakehouse-iceberg
cd lakehouse-iceberg

python3.12 -m venv .venv
source .venv/bin/activate

pip install --upgrade pip
pip install pyspark==3.5.3 jupyterlab ipykernel
```

### Passo 2 — Executar o pipeline completo sequencialmente

Execute todos os scripts a partir da raiz do projeto utilizando o interpretador da `.venv`.

> **Regra de ouro do warehouse:** nunca edite, apague ou mova arquivos manualmente dentro de `warehouse_spark/`. Toda interação com os dados deve ocorrer exclusivamente via Spark/Iceberg.

```bash
# Etapa 1: Inicializa os namespaces (bronze, silver, gold) e inspeciona o CSV bruto
./.venv/bin/python src/00_setup_catalog.py

# Etapa 2: Cria local.bronze.orders particionada por mês e ingere os 5.000 registros iniciais
./.venv/bin/python src/01_ingest_bronze.py

# Etapa 3: Evolui o schema (order_status), adiciona o Lote 2 (+4 linhas = 5.004) e valida Time Travel
./.venv/bin/python src/02_schema_evolution_timetravel.py

# Etapa 4: Deduplica e executa MERGE INTO em local.silver.orders (5.002 pedidos únicos)
./.venv/bin/python src/03_silver_merge.py

# Etapa 5: Constrói as tabelas analíticas em local.gold e reconcilia $5.110.891,64
./.venv/bin/python src/04_gold_analytics.py
```

*(Nota: os scripts `01` e `02` executam `append()` na camada Bronze para demonstrar o empilhamento histórico de snapshots; portanto, rode-os uma vez em um warehouse limpo, enquanto `00`, `03` e `04` são totalmente idempotentes e podem ser reexecutados a qualquer momento).*

---

## 7. Como Auditar nos Notebooks

O diretório `notebooks/` contém três cadernos interativos prontos para inspecionar os dados e os metadados internos do Iceberg:

1. **`notebooks/01_exploracao_bronze.ipynb`:** valida o schema de `local.bronze.orders`, distribuição temporal (`2022-01-01` a `2035-09-09`), snapshots, partições ocultas (`.partitions`) e arquivos Parquet gerados (`.files`).
2. **`notebooks/02_exploracao_silver.ipynb`:** compara contagens e duplicatas entre `bronze.orders` (`5.004` linhas / `2` duplicatas) e `silver.orders` (`5.002` linhas / `0` duplicatas), audita a evolução dos pedidos `10001`, `10002`, `10003`, `99001` e `99002`, confere zero nulos e inspeciona `.snapshots` e `.partitions` da Silver.
3. **`notebooks/03_exploracao_gold.ipynb`:** reconcilia receita e volume entre `silver.orders`, `gold.sales_monthly_category` e `gold.sales_by_status` (`diff_receita = 0.0`), ranqueia os Top 10 meses/categorias/regiões por receita e audita os snapshots das tabelas Gold.

### Como abrir os notebooks

```bash
./.venv/bin/jupyter lab
```

Selecione o kernel Python correspondente à `.venv` do projeto e execute as células em ordem.

> **Atenção — Sempre execute `spark.stop()` ao concluir cada notebook:**
> Todos os três notebooks possuem `spark.stop()` na última célula. Sempre execute essa célula (ou encerre o kernel do notebook) antes de iniciar outro notebook ou rodar scripts em `src/`. Isso libera memória da JVM local e evita conflitos de concorrência ou *locks* de metadados no `HadoopCatalog` local (`warehouse_spark/`).

---

## 8. Evolução do Projeto (Próximas Features Recomendadas)

Para continuar evoluindo este laboratório rumo a um Lakehouse de nível produtivo, estas são as próximas implementações recomendadas:

- **Manutenção de Tabelas Iceberg (Table Maintenance):** criar um script `src/05_table_maintenance.py` executando stored procedures nativas do Iceberg (`CALL local.system.expire_snapshots(...)`, `CALL local.system.rewrite_data_files(...)` para compactação de *small files* e `CALL local.system.remove_orphan_files(...)`).
- **Data Quality Automatizado:** acoplar contratos de dados e validações declarativas entre camadas com **Pandera** (PySpark), **Soda Core** ou **Great Expectations** (bloqueando o `MERGE INTO` na Silver caso regras críticas falhem).
- **Orquestração & Transformação:** orquestrar a DAG completa (`Bronze -> Silver -> Gold -> Maintenance`) com **Apache Airflow** ou **Prefect**, ou modelar as transformações SQL das camadas Silver/Gold usando **dbt** (`dbt-spark`).
- **Consulta Multi-Engine (Zero-Copy):** conectar **DuckDB** (extensão `iceberg`) ou **Trino** diretamente às tabelas em `warehouse_spark/` para demonstrar interoperabilidade aberta: múltiplos motores lendo os mesmos arquivos Parquet/Iceberg sem cópia de dados.
- **Testes Automatizados e CI:** adicionar suíte **pytest** com sessões Spark efêmeras (`tmp_path`) testando regras de deduplicação, evolução de schema e reconciliação financeira em cada Pull Request via **GitHub Actions**.
- **Dashboard Analítico:** construir uma aplicação **Streamlit** ou painel no **Metabase** consumindo `local.gold.sales_monthly_category` e `local.gold.sales_by_status`.

---

## 9. Como Levar para a Nuvem

A grande vantagem do Apache Iceberg é desacoplar o código PySpark da infraestrutura física. A lógica SQL/DataFrame construída em `src/01` a `src/04` permanece praticamente idêntica na nuvem — muda-se apenas a configuração do catálogo e do Object Storage em `src/spark_session.py`:

| Componente | Local (Este Projeto) | AWS | Google Cloud (GCP) | Microsoft Azure | Magalu Cloud (MGC) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Storage (Warehouse)** | Filesystem local (`warehouse_spark/`) | Amazon S3 (`s3a://bucket/warehouse`) | Cloud Storage (`gs://bucket/warehouse`) | ADLS Gen2 (`abfss://container@account.dfs.core.windows.net/warehouse`) | **Magalu Object Storage** (API compatível com S3 via `s3a://bucket/warehouse` + `endpoint` regional, ex.: `br-se1.magaluobjects.com`) |
| **Catálogo Iceberg** | `HadoopCatalog` (`type=hadoop`) | **AWS Glue Data Catalog** (`type=glue`) ou Iceberg REST Catalog | **BigLake Metastore** / Dataproc Metastore / REST Catalog | **Unity Catalog** / Azure Purview / Iceberg REST Catalog (ex.: Polaris / Lakekeeper) | **Iceberg REST Catalog** (`type=rest`: Lakekeeper, Apache Polaris ou Nessie) ou `JdbcCatalog` (`type=jdbc` em **Magalu DBaaS PostgreSQL**) |
| **Compute (Spark)** | PySpark `local[*]` (JVM local) | AWS EMR, AWS Glue Jobs ou Amazon Athena | Cloud Dataproc ou BigQuery Spark | Azure Synapse Spark, Azure Databricks ou Microsoft Fabric | **Apache Spark no Magalu Kubernetes** (*Spark Operator* em cluster K8s gerenciado) ou VMs Linux MGC |

> **Dica para Magalu Cloud (Nuvem Soberana / S3-Compatible):** como o **Magalu Object Storage** fala o protocolo S3 nativamente, basta configurar o `S3FileIO` do Iceberg (ou `spark.hadoop.fs.s3a.endpoint`) apontando para a região brasileira da Magalu Cloud e acoplar um catálogo open-source (`rest` ou `jdbc`), garantindo soberania de dados no Brasil (LGPD), baixa latência nacional e zero *vendor lock-in*.

> **Aviso crítico para Produção:** o `HadoopCatalog` (`spark.sql.catalog.<name>.type = hadoop`) é ideal para estudos locais porque não exige servidor externo, mas **não deve ser usado em produção sobre Object Stores (S3, GCS, ADLS, Magalu Object Storage)**. Sistemas de armazenamento de objetos não oferecem `rename` atômico nativo de arquivos como um filesystem POSIX, o que pode causar condições de corrida entre escritores concorrentes. Em produção, substitua `type = hadoop` por um catálogo transacional como **`glue`** (AWS Glue) ou **`rest`** / **`jdbc`** (Apache Polaris, Lakekeeper, Nessie, Unity Catalog, etc.), mantendo o restante das queries Iceberg intacto.

---

## 10. Referências e Leituras Recomendadas

- **[Apache Iceberg — Official Documentation](https://iceberg.apache.org/docs/latest/):** guia oficial de configuração com Spark, DDL, DML (`MERGE INTO`), Metadata Tables e Procedures de manutenção.
- **[Apache Iceberg Table Spec](https://iceberg.apache.org/spec/):** especificação técnica formal do formato (snapshots, manifest lists, manifests, Field IDs e garantias de concorrência otimista).
- ***Apache Iceberg: The Definitive Guide* (Tomer Shiran, Jason Hughes & Alex Merced — O'Reilly):** obra de referência aprofundando arquitetura Lakehouse, otimização de performance, compactação e catálogos em produção.
- ***Fundamentos de Engenharia de Dados (Fundamentals of Data Engineering)* (Joe Reis & Matt Housley — O'Reilly):** base conceitual sobre ciclo de vida da engenharia de dados, modelagem, armazenamento desacoplado e governança.

---

<a id="english"></a>

# 🇺🇸 English

Comprehensive hands-on study manual and portfolio project demonstrating how to build an end-to-end **transactional Data Lakehouse** with **PySpark 3.5.3** and **Apache Iceberg 1.7.1**, structured around the **Medallion Architecture (`Bronze` -> `Silver` -> `Gold`)** and governed by specifications (**OpenSpec**) and an auditable prompt log.

### Table of Contents

1. [Why Does Apache Iceberg Exist? (The Problem)](#1-why-does-apache-iceberg-exist-the-problem)
2. [Core Concepts (Under the Hood)](#2-core-concepts-under-the-hood)
3. [Project Architecture](#3-project-architecture)
4. [What Was Built (Steps 1 to 5)](#4-what-was-built-steps-1-to-5)
5. [Tech Stack & Folder Structure](#5-tech-stack--folder-structure)
6. [How to Clone and Run from Scratch](#6-how-to-clone-and-run-from-scratch)
7. [How to Audit in Jupyter Notebooks](#7-how-to-audit-in-jupyter-notebooks)
8. [Project Roadmap (Recommended Next Features)](#8-project-roadmap-recommended-next-features)
9. [How to Take It to the Cloud](#9-how-to-take-it-to-the-cloud)
10. [References & Recommended Reading](#10-references--recommended-reading)

---

## 1. Why Does Apache Iceberg Exist? (The Problem)

Traditional Data Lakes (built solely on directories of Parquet/ORC/CSV files backed by Hive Metastore) delivered low-cost scalable storage, but suffered from severe consistency, governance, and performance limitations:

| Traditional Data Lake Problem (Hive / Raw Parquet) | Apache Iceberg Solution |
| :--- | :--- |
| **Lack of ACID transactions:** mid-job failures leave partial or corrupted files immediately visible to concurrent readers. | **Atomic commits & snapshot isolation:** readers only see new data after an atomic pointer swap to the new `metadata.json`. |
| **No reliable `UPDATE` / `DELETE` / `MERGE`:** updating a single row requires manually rewriting entire partitions, with high operational risk. | **Full transactional DML (`MERGE INTO`, `UPDATE`, `DELETE`):** native row-level updates via *Copy-on-Write* (CoW) or *Merge-on-Read* (MoR). |
| **Dangerous Schema Evolution:** renaming, reordering, or dropping/recreating columns breaks name/position readers or resurrects stale data ("zombie columns"). | **Safe Schema Evolution via Field IDs:** every column is tracked by a unique immutable integer ID; adding, renaming, or reordering columns is a metadata-only operation with zero Parquet rewrites. |
| **Rigid Hive-style partitioning:** requires extra physical columns (`year=2026/month=12`), couples queries to physical folder layouts, and prevents changing granularity without rewriting the entire table. | **Hidden Partitioning & Partition Evolution:** transforms such as `months(order_date)` live in metadata; users simply filter `WHERE order_date >= ...`, and partition specs can evolve in-place without rewriting historical files. |
| **No history or audit trail:** overwriting data destroys previous states, making it impossible to reproduce historical reports or roll back bad writes quickly. | **Time Travel & Rollback:** every mutation creates an immutable `snapshot_id` queryable via `VERSION AS OF` / `TIMESTAMP AS OF`, enabling instant auditing and rollback. |
| **Object Storage `LIST` bottleneck:** query engines must list thousands of directories and files on S3/GCS/ADLS just to plan a query. | **Manifest-driven query planning (O(1) catalog lookup):** *Manifest Files* index exact Parquet file paths along with column-level statistics (`min`/`max`, null counts) for fast *Data Skipping*. |

---

## 2. Core Concepts (Under the Hood)

### Iceberg Metadata Hierarchy

Unlike the Hive model (where "the folder is the table"), in Apache Iceberg **metadata defines the table**. Every read and write traverses an immutable tree of pointers:

```text
[ Iceberg Catalog (local) ]
         │
         │  Atomic pointer to the current table metadata version
         ▼
[ Table Metadata File (v1.metadata.json, v2.metadata.json, ...) ]
  • Current schema & schema history (Field IDs)
  • Partition Spec (e.g., months(order_date))
  • Full list of Snapshots + current-snapshot-id
         │
         ▼
[ Manifest List (snap-<snapshot_id>.avro) ]
  • Represents ONE specific Snapshot in time
  • Lists all Manifest Files belonging to that snapshot
  • Stores partition key bounds (min/max) for fast partition pruning
         │
         ├──► [ Manifest File A (*.avro) ] ──► Per-column stats (row_count, null_count, lower/upper bounds)
         │             ├──► data/order_date_month=2022-01/part-00001.parquet
         │             └──► data/order_date_month=2022-02/part-00002.parquet
         │
         └──► [ Manifest File B (*.avro) ] ──► Created during a new append / merge
                       └──► data/order_date_month=2026-12/part-00003.parquet
```

### Field IDs, Hidden Partitioning, and Time Travel

- **Field IDs:** every column created in Iceberg is assigned a unique numeric identifier (`1: order_id`, `2: order_date`, ..., `14: order_status`). When we run `ALTER TABLE local.bronze.orders ADD COLUMN order_status STRING`, historical Parquet files remain untouched: when reading them under the evolved schema, Iceberg detects that Field ID `14` is absent in those older files and projects `NULL` automatically at read time.
- **Hidden Partitioning:** by declaring `PARTITIONED BY (months(order_date))`, Iceberg computes monthly partition buckets directly from `order_date` (`DATE`). Analysts never need to maintain or filter on synthetic columns like `year_month` to benefit from partition pruning.
- **Time Travel:** because previous Parquet data files and manifest trees remain intact until an explicit snapshot expiration routine runs, any historical state can be queried via `SELECT * FROM local.bronze.orders VERSION AS OF <snapshot_id>`.

### Virtual Metadata Tables

Iceberg exposes its internal metadata layers as relational tables directly queryable through Spark SQL:

| Virtual Table | Example SQL Query | What It Reveals |
| :--- | :--- | :--- |
| **`.snapshots`** | `SELECT * FROM local.bronze.orders.snapshots` | Complete commit log (`committed_at`, `snapshot_id`, `operation`, and metrics map in `summary`). |
| **`.partitions`** | `SELECT * FROM local.bronze.orders.partitions` | Physical distribution across hidden partitions (`partition`, `record_count`, `file_count`). |
| **`.files`** | `SELECT * FROM local.bronze.orders.files` | Inventory of active Parquet data files in the current snapshot (`file_path`, `record_count`, `file_size_in_bytes`, column bounds). |

---

## 3. Project Architecture

This pipeline implements the **Medallion Architecture** entirely on Apache Iceberg tables managed by the `local` catalog (`HadoopCatalog` backed by `warehouse_spark/`), with zero direct filesystem shortcuts:

```text
+---------------------------------------------------+
|                    RAW SOURCE                     |
|  data/raw/ecommerce_sales_analytics_5000.csv      |
|  • 5,000 rows | 12 columns | M/d/yyyy dates       |
+-------------------------+-------------------------+
                          │
                          │  src/01_ingest_bronze.py
                          │  Explicit type casting + _ingested_at
                          │  PARTITIONED BY (months(order_date))
                          ▼
+---------------------------------------------------+
|               BRONZE LAYER (Iceberg)              |
|               local.bronze.orders                 |
|  • Snapshot 1 (Batch 1): 5,000 rows (165 months)  |
|                         │                         |
|  src/02_schema_evolution_timetravel.py            |
|  • ALTER TABLE ADD COLUMN order_status STRING     |
|  • Append Batch 2 (+4 rows) -> Total: 5,004       |
|    - 10001, 10002 re-sent with DELIVERED          |
|    - 99001, 99002 new orders with PROCESSING      |
|    - Historical rows (e.g., 10003) remain NULL    |
|  • Time Travel validates 5,000 rows at Snapshot 1 |
+-------------------------+-------------------------+
                          │
                          │  src/03_silver_merge.py
                          │  ROW_NUMBER() by order_id (_ingested_at DESC)
                          │  COALESCE(order_status, 'LEGACY')
                          │  Transactional MERGE INTO (Upsert)
                          ▼
+---------------------------------------------------+
|               SILVER LAYER (Iceberg)              |
|               local.silver.orders                 |
|  • 5,002 deduplicated & validated unique orders   |
|  • 0 nulls | 4,998 LEGACY | 2 DELIVERED           |
|            | 2 PROCESSING                         |
|  • Reconciled net revenue: $5,110,891.64          |
+------------+-------------------------+------------+
             │                         │
             │ src/04_gold_analytics.py│ CREATE OR REPLACE TABLE ... AS SELECT
             ▼                         ▼
+--------------------------+  +--------------------------+
|   GOLD LAYER (Iceberg)   |  |   GOLD LAYER (Iceberg)   |
|    local.gold.           |  |    local.gold.           |
|  sales_monthly_category  |  |     sales_by_status      |
| • 2,176 rows             |  | • 3 rows                 |
| • Month x Category x Reg.|  | • KPIs by order_status   |
| • Sum: $5,110,891.64     |  | • Sum: $5,110,891.64     |
| • diff_vs_silver = 0.0   |  | • diff_vs_silver = 0.0   |
+--------------------------+  +--------------------------+
```

---

## 4. What Was Built (Steps 1 to 5)

| Step | Main Script | Concepts Practiced | Validated Results |
| :---: | :--- | :--- | :--- |
| **1** | `src/00_setup_catalog.py` | Centralized `SparkSession` factory (`src/spark_session.py`), Iceberg extensions, `HadoopCatalog` (`local`), namespace DDL, and raw CSV profiling. | Namespaces `local.bronze`, `local.silver`, and `local.gold` created and validated; raw CSV schema inspected (5,000 records, 12 columns). |
| **2** | `src/01_ingest_bronze.py` | Bronze ingestion with explicit schema casting (`to_date` with `M/d/yyyy` format), `_ingested_at` audit metadata, *Hidden Partitioning* (`months(order_date)`), and `.snapshots` / `.partitions` inspection. | Table `local.bronze.orders` loaded with **5,000 initial records** automatically distributed across **165 monthly partitions** (`165` Parquet files). |
| **3** | `src/02_schema_evolution_timetravel.py` | Online *Schema Evolution* (`ALTER TABLE ... ADD COLUMN order_status STRING`), incremental Batch 2 append, and historical querying via *Time Travel* (`VERSION AS OF`). | Column `order_status` added without rewriting existing files; Batch 2 (+4 rows) brings Bronze to **5,004 records** (`10003` and older rows read as `NULL`, `10001`/`10002` as `DELIVERED`, `99001`/`99002` as `PROCESSING`); *Time Travel* against the first snapshot confirms **5,000 rows**. |
| **4** | `src/03_silver_merge.py` | Deterministic deduplication via Window Function (`ROW_NUMBER`), null standardization (`COALESCE`), idempotent transactional upsert (`MERGE INTO`), and data quality assertions. | Table `local.silver.orders` populated with **5,002 unique orders** (`0` duplicates, `0` nulls): **`4,998 LEGACY`**, **`2 DELIVERED`** (`10001`, `10002`), and **`2 PROCESSING`** (`99001`, `99002`). |
| **5** | `src/04_gold_analytics.py` | Business KPI aggregations, atomic idempotent replacement (`CREATE OR REPLACE TABLE ... USING iceberg AS SELECT ...`), and cross-layer financial reconciliation. | `local.gold.sales_monthly_category` (**2,176 rows**) and `local.gold.sales_by_status` (**3 rows**), both totaling **5,002 orders** and reconciling **`$5,110,891.64`** (`diff_vs_silver = 0.0`). |

> **Important technical note on `MERGE INTO` in Step 4:** under the Apache Iceberg 1.7.1 specification (`DataOperations`), the `operation` field in the `.snapshots` metadata table records the underlying physical commit primitive (`append`, `overwrite`, `replace`, or `delete`). During the **initial load** into an empty `local.silver.orders` table—where no existing files need to be rewritten or deleted and only `WHEN NOT MATCHED THEN INSERT *` produces new data files—Iceberg optimizes the `MERGE INTO` commit as `operation = append` (`5,002` records across `165` partitions). Subsequent runs that modify existing records via *Copy-on-Write* record `operation = overwrite`.

---

## 5. Tech Stack & Folder Structure

### Tech Stack

- **Language:** Python `3.12` (isolated inside `.venv`)
- **Distributed Compute Engine:** PySpark `3.5.3`
- **Open Table Format:** Apache Iceberg `1.7.1` (`org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1`)
- **JVM Runtime:** Java `17` (OpenJDK 17)
- **Iceberg Catalog:** Local `HadoopCatalog` (`spark.sql.catalog.local`, warehouse stored in `warehouse_spark/`)
- **Interactive Exploration:** JupyterLab / Jupyter Notebooks (`ipykernel`)
- **Engineering & AI Governance:** OpenSpec (`openspec/`) + AI Agent & Prompt Governance (`AGENTS.md` and `docs/prompts/`)

### Repository Folder Structure

```text
lakehouse-iceberg/
├── AGENTS.md                                          # Architectural and governance rules for AI coding agents
├── README.md                                          # Bilingual study manual & portfolio documentation (PT-BR / EN)
├── .gitignore                                         # Ignores .venv/, warehouse_spark/, .vscode/, and .DS_Store
├── data/
│   └── raw/
│       └── ecommerce_sales_analytics_5000.csv         # Raw e-commerce sales dataset (5,000 rows)
├── src/
│   ├── spark_session.py                               # Centralized SparkSession factory + Iceberg 1.7.1 config
│   ├── 00_setup_catalog.py                            # Step 1: Namespace creation & raw CSV inspection
│   ├── 01_ingest_bronze.py                            # Step 2: Bronze ingestion with monthly Hidden Partitioning
│   ├── 02_schema_evolution_timetravel.py              # Step 3: Schema Evolution, Batch 2 append & Time Travel
│   ├── 03_silver_merge.py                             # Step 4: Deduplication, null handling & MERGE INTO upsert
│   └── 04_gold_analytics.py                           # Step 5: Gold analytical aggregations & reconciliation
├── notebooks/
│   ├── 01_exploracao_bronze.ipynb                     # Interactive Bronze layer & Iceberg metadata audit
│   ├── 02_exploracao_silver.ipynb                     # Bronze vs. Silver deduplication & snapshot audit
│   └── 03_exploracao_gold.ipynb                       # Gold business KPIs & Silver vs. Gold reconciliation
├── openspec/
│   ├── config.yaml                                    # Spec-driven OpenSpec workflow configuration
│   ├── specs/                                         # Base project specifications directory
│   └── changes/
│       ├── gold-analytics/                            # Step 5 change artifacts (proposal.md, design.md, tasks.md)
│       └── archive/                                   # Archived history of completed spec changes
│           ├── 2026-12-16-setup-spark-catalog/
│           ├── 2026-12-17-bronze-ingestion/
│           ├── 2026-12-17-schema-evolution-timetravel/
│           └── 2026-12-17-silver-merge/
├── docs/
│   └── prompts/                                       # Auditable log of all prompts and AI responses
│       ├── prompt-001-setup-do-ambiente-e-catalogo.md
│       ├── prompt-002-execucao-etapa-1-openspec.md
│       ├── prompt-003-ingestao-na-camada-bronze.md
│       ├── prompt-004-schema-evolution-timetravel.md
│       ├── prompt-005-silver-merge.md
│       ├── prompt-006-renomeacao-silver-orders.md
│       ├── prompt-007-gold-analytics.md
│       ├── prompt-008-documentacao-readme-bilingue.md
│       └── prompt-009-inclusao-magalu-cloud-readme.md
└── warehouse_spark/                                   # [Generated at runtime / gitignored] Parquet data + Iceberg metadata
```

---

## 6. How to Clone and Run from Scratch

### Prerequisites

1. **Java 17** installed and available on your `PATH` (e.g., `brew install openjdk@17` on macOS or `sudo apt install openjdk-17-jdk` on Ubuntu/Debian). Verify with `java -version`.
2. **Python 3.12** installed.
3. **Internet access on the first run** so Spark can automatically resolve and cache `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1` from Maven Central (`~/.ivy2`).

### Step 1 — Clone the repository and create the `.venv` environment

```bash
git clone <REPOSITORY_URL> lakehouse-iceberg
cd lakehouse-iceberg

python3.12 -m venv .venv
source .venv/bin/activate

pip install --upgrade pip
pip install pyspark==3.5.3 jupyterlab ipykernel
```

### Step 2 — Run the end-to-end pipeline sequentially

Execute all scripts from the repository root using the `.venv` Python interpreter.

> **Warehouse golden rule:** never manually edit, delete, rename, or move files inside `warehouse_spark/`. Every read and write must go exclusively through Spark/Iceberg APIs or SQL.

```bash
# Step 1: Initialize namespaces (bronze, silver, gold) and inspect the raw CSV
./.venv/bin/python src/00_setup_catalog.py

# Step 2: Create local.bronze.orders partitioned by month and ingest the initial 5,000 records
./.venv/bin/python src/01_ingest_bronze.py

# Step 3: Evolve schema (order_status), append Batch 2 (+4 rows = 5,004) and validate Time Travel
./.venv/bin/python src/02_schema_evolution_timetravel.py

# Step 4: Deduplicate and execute MERGE INTO on local.silver.orders (5,002 unique orders)
./.venv/bin/python src/03_silver_merge.py

# Step 5: Build analytical tables in local.gold and reconcile $5,110,891.64
./.venv/bin/python src/04_gold_analytics.py
```

*(Note: scripts `01` and `02` deliberately perform `append()` operations on the Bronze layer to demonstrate snapshot history accumulation, so run them once on a clean warehouse; scripts `00`, `03`, and `04` are idempotent and safe to re-run at any time).*

---

## 7. How to Audit in Jupyter Notebooks

The `notebooks/` folder provides three interactive Jupyter notebooks to inspect both business data and Iceberg's internal metadata tables:

1. **`notebooks/01_exploracao_bronze.ipynb`:** audits the `local.bronze.orders` schema, date coverage (`2022-01-01` to `2035-09-09`), snapshots, hidden monthly partitions (`.partitions`), and active Parquet data files (`.files`).
2. **`notebooks/02_exploracao_silver.ipynb`:** compares row counts and duplicates between `bronze.orders` (`5,004` rows / `2` duplicates) and `silver.orders` (`5,002` rows / `0` duplicates), traces key orders (`10001`, `10002`, `10003`, `99001`, `99002`), verifies zero nulls across critical columns, and inspects Silver `.snapshots` and `.partitions`.
3. **`notebooks/03_exploracao_gold.ipynb`:** reconciles order counts and gross revenue across `silver.orders`, `gold.sales_monthly_category`, and `gold.sales_by_status` (`diff_receita = 0.0`), explores Top 10 month/category/region combinations by revenue, and inspects Gold snapshot history.

### Launching JupyterLab

```bash
./.venv/bin/jupyter lab
```

Select the `.venv` Python kernel and execute cells top-to-bottom.

> **Important — Always run `spark.stop()` when finishing a notebook:**
> Each notebook includes `spark.stop()` in its final cell. Always run that cell (or shut down the notebook kernel) before switching to another notebook or executing CLI scripts in `src/`. Doing so releases local JVM resources and prevents metadata concurrency conflicts or locks on the local `HadoopCatalog` (`warehouse_spark/`).

---

## 8. Project Roadmap (Recommended Next Features)

To evolve this lab toward a production-grade Lakehouse platform, the following enhancements are recommended:

- **Iceberg Table Maintenance:** add `src/05_table_maintenance.py` invoking native Iceberg stored procedures (`CALL local.system.expire_snapshots(...)`, `CALL local.system.rewrite_data_files(...)` for small-file compaction, and `CALL local.system.remove_orphan_files(...)`).
- **Automated Data Quality Gates:** enforce declarative data contracts between layers using **Pandera** (PySpark), **Soda Core**, or **Great Expectations** (halting Silver `MERGE INTO` pipelines if critical assertions fail).
- **Orchestration & Transformation:** schedule the full DAG (`Bronze -> Silver -> Gold -> Maintenance`) with **Apache Airflow** or **Prefect**, or manage Silver/Gold SQL transformations with **dbt** (`dbt-spark`).
- **Multi-Engine Zero-Copy Queries:** query the exact same Iceberg tables in `warehouse_spark/` using **DuckDB** (`iceberg` extension) or **Trino**, showcasing open table format interoperability without data duplication.
- **Automated Testing & CI:** build a **pytest** suite using ephemeral Spark sessions (`tmp_path`) to test deduplication, schema evolution, and financial reconciliation on every Pull Request via **GitHub Actions**.
- **BI & Executive Dashboard:** build an interactive **Streamlit** app or **Metabase** dashboard powered by `local.gold.sales_monthly_category` and `local.gold.sales_by_status`.

---

## 9. How to Take It to the Cloud

One of Apache Iceberg's greatest strengths is decoupling PySpark application logic from physical storage infrastructure. The SQL and DataFrame code in `src/01` through `src/04` stays virtually unchanged in the cloud—only the catalog and object storage properties in `src/spark_session.py` change:

| Component | Local (This Project) | AWS | Google Cloud (GCP) | Microsoft Azure | Magalu Cloud (MGC) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Storage (Warehouse)** | Local filesystem (`warehouse_spark/`) | Amazon S3 (`s3a://bucket/warehouse`) | Cloud Storage (`gs://bucket/warehouse`) | ADLS Gen2 (`abfss://container@account.dfs.core.windows.net/warehouse`) | **Magalu Object Storage** (S3-compatible API via `s3a://bucket/warehouse` + regional `endpoint`, e.g., `br-se1.magaluobjects.com`) |
| **Iceberg Catalog** | `HadoopCatalog` (`type=hadoop`) | **AWS Glue Data Catalog** (`type=glue`) or Iceberg REST Catalog | **BigLake Metastore** / Dataproc Metastore / REST Catalog | **Unity Catalog** / Azure Purview / Iceberg REST Catalog (e.g., Polaris / Lakekeeper) | **Iceberg REST Catalog** (`type=rest`: Lakekeeper, Apache Polaris, or Nessie) or `JdbcCatalog` (`type=jdbc` on **Magalu DBaaS PostgreSQL**) |
| **Compute (Spark)** | PySpark `local[*]` (local JVM) | AWS EMR, AWS Glue Jobs, or Amazon Athena | Cloud Dataproc or BigQuery Spark | Azure Synapse Spark, Azure Databricks, or Microsoft Fabric | **Apache Spark on Magalu Kubernetes** (*Spark Operator* on managed K8s) or MGC Linux VMs |

> **Tip for Magalu Cloud (Brazilian Sovereign Cloud / S3-Compatible):** because **Magalu Object Storage** natively implements the S3 API, you simply point Iceberg's `S3FileIO` (or `spark.hadoop.fs.s3a.endpoint`) to a Brazilian Magalu Cloud region and pair it with an open-source `rest` or `jdbc` catalog—achieving local data sovereignty (LGPD), low domestic latency, and zero vendor lock-in.

> **Critical Production Note:** `HadoopCatalog` (`spark.sql.catalog.<name>.type = hadoop`) is convenient for single-machine local learning because it requires no external catalog service, **but it must not be used in production on cloud Object Stores (S3, GCS, ADLS, Magalu Object Storage)**. Object stores lack atomic POSIX file rename semantics, exposing `HadoopCatalog` to race conditions under concurrent writers. In production, replace `type = hadoop` with a transactional catalog backend such as **`glue`** (AWS Glue) or **`rest`** / **`jdbc`** (Apache Polaris, Lakekeeper, Project Nessie, Unity Catalog, etc.) while keeping your Iceberg SQL and PySpark pipelines unchanged.

---

## 10. References & Recommended Reading

- **[Apache Iceberg — Official Documentation](https://iceberg.apache.org/docs/latest/):** official reference for Spark configuration, DDL, DML (`MERGE INTO`), Metadata Tables, and maintenance procedures.
- **[Apache Iceberg Table Spec](https://iceberg.apache.org/spec/):** formal specification covering table metadata, snapshots, manifest lists, manifests, Field IDs, and optimistic concurrency guarantees.
- ***Apache Iceberg: The Definitive Guide* (Tomer Shiran, Jason Hughes & Alex Merced — O'Reilly):** in-depth guide to Lakehouse architecture, query optimization, compaction strategies, and production catalogs.
- ***Fundamentals of Data Engineering* (*Fundamentos de Engenharia de Dados*) (Joe Reis & Matt Housley — O'Reilly):** foundational principles covering the data engineering lifecycle, decoupled storage/compute, data modeling, and governance.
