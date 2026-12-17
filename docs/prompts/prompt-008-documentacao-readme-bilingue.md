# Etapa 6 — Documentação Bilíngue e Manual de Estudos (README.md)

## PROMPT

Crie/atualize o arquivo `README.md` na raiz do repositório `lakehouse-iceberg` para servir como um manual completo de estudos e documentação de portfólio bilíngue (Português e Inglês).

Requisitos:
1. Primeiro, verifique os arquivos reais do repositório (`src/`, `notebooks/`, `openspec/changes/`, `docs/prompt/` e `data/raw/`) para garantir que todos os nomes de arquivos, caminhos, scripts e comandos citados no README correspondam exatamente ao projeto atual (corrija qualquer diferença se houver).
2. Estruture o `README.md` com um seletor de âncoras no topo (`🇧🇷 Português` | `🇺🇸 English`), seguido pela **versão completa em Português** e, logo abaixo (separado por `---`), a **versão completa em Inglês** mantendo a mesma estrutura e nível de detalhe.
3. Ambas as versões devem conter as seguintes seções:
   - **Por que o Apache Iceberg existe? (O Problema):** tabela comparando problemas de Data Lakes tradicionais (falta de ACID, sem UPDATE/DELETE/MERGE confiável, Schema Evolution perigosa, particionamento rígido Hive, sem histórico, gargalo de `LIST`) com as soluções do Iceberg.
   - **Conceitos-Chave (por baixo dos panos):** diagrama em texto da hierarquia de metadados (`Catalog` -> `metadata.json` -> `Manifest List` -> `Manifest File` -> `Parquet`), explicação de Field IDs/Time Travel e as tabelas virtuais `.snapshots`, `.partitions` e `.files`.
   - **Arquitetura do Projeto:** diagrama ASCII do fluxo Medalhão (`data/raw/*.csv` -> `local.bronze.orders` -> `ALTER TABLE` + Lote 2 -> `local.silver.orders` com `MERGE INTO` -> `local.gold.sales_monthly_category` e `local.gold.sales_by_status`).
   - **O que foi construído (Etapas 1 a 5):** tabela resumindo cada script, conceito praticado e resultados validados:
     - Bronze: 5.000 registros iniciais, 165 partições mensais (`months(order_date)`).
     - Schema Evolution & Time Travel: coluna `order_status`, Lote 2 (+4 linhas, total 5.004, `10003` NULL, `10001/10002` DELIVERED, `99001/99002` PROCESSING), Time Travel validando 5.000 linhas no snapshot anterior.
     - Silver: `local.silver.orders` deduplicada com 5.002 pedidos únicos (`4.998 LEGACY`, `2 DELIVERED`, `2 PROCESSING`), destacando a observação de que a primeira carga do `MERGE INTO` em tabela vazia é otimizada como `append`.
     - Gold: `sales_monthly_category` (2.176 linhas) e `sales_by_status` (3 linhas), reconciliando exatamente `$5.110.891,64` (`diff_vs_silver = 0.0`).
   - **Stack Tecnológica & Estrutura de Pastas** (Python 3.12, PySpark 3.5.3, Apache Iceberg 1.7.1, Java 17, HadoopCatalog, Jupyter Notebooks, OpenSpec).
   - **Como Clonar e Executar do Zero:** pré-requisitos, criação do `.venv`, instalação de dependências e execução sequencial de `01` a `04`.
   - **Como Auditar nos Notebooks:** instruções de uso de `01_exploracao_bronze.ipynb`, `02_exploracao_silver.ipynb` e `03_exploracao_gold.ipynb`, lembrando de rodar `spark.stop()` para evitar lock no HadoopCatalog local.
   - **Evolução do Projeto (Próximas Features Recomendadas):** manutenção Iceberg (`expire_snapshots`, `rewrite_data_files`, `remove_orphan_files`), Data Quality (Great Expectations/Soda/Pandera), orquestração (Airflow/Prefect/dbt), DuckDB/Trino, testes/CI com pytest + GitHub Actions e dashboard (Streamlit/Metabase).
   - **Como Levar para a Nuvem:** tabela mapeando Local vs. AWS vs. GCP vs. Azure (Storage, Catálogo e Compute) e observação sobre trocar `HadoopCatalog` por `glue` ou `rest` em produção.
   - **Referências e Leituras Recomendadas:** Documentação oficial do Iceberg, *Apache Iceberg: The Definitive Guide*, Iceberg Table Spec e *Fundamentos de Engenharia de Dados*.
4. Registre este prompt em `docs/prompt/` seguindo a numeração do repositório.
5. Ao finalizar, não faça commit automaticamente — apenas me mostre o `git status` e um resumo do que foi criado.

## RESPOSTA GERADA PELA IA

Todos os diretórios e arquivos reais do repositório (`src/`, `notebooks/`, `openspec/changes/`, `docs/prompts/` e `data/raw/`) foram verificados antes da redação, alinhando os seguintes detalhes técnicos na documentação:

- **Diretório real de governança de prompts**: o repositório utiliza `docs/prompts/` (no plural, conforme `AGENTS.md` e os arquivos `prompt-001` a `prompt-007`), corrigindo a referência `docs/prompt/` na árvore de diretórios e no registro deste prompt (`docs/prompts/prompt-008-documentacao-readme-bilingue.md`).
- **Scripts reais em `src/`**: além dos scripts `01_ingest_bronze.py` a `04_gold_analytics.py` e `spark_session.py`, o bootstrap `src/00_setup_catalog.py` (Etapa 1) também foi incluído tanto na tabela das Etapas 1 a 5 quanto na sequência de execução do zero.
- **Dependências reais da `.venv`**: como o projeto não possui arquivo `requirements.txt` versionado, o guia de instalação do zero explicita o comando direto `pip install pyspark==3.5.3 jupyterlab ipykernel` sobre Python `3.12` e Java `17` (`OpenJDK 17`).
- **Artefatos OpenSpec**: árvore atualizada refletindo `openspec/changes/gold-analytics/` ativo e as quatro changes arquivadas em `openspec/changes/archive/`.

O arquivo `README.md` foi criado na raiz do projeto com seletor de idiomas no topo (`🇧🇷 Português` | `🇺🇸 English`) e duas versões completas e espelhadas contendo todas as 10 seções exigidas:

1. Comparativo Data Lake tradicional vs. Apache Iceberg.
2. Hierarquia interna de metadados (`Catalog` -> `metadata.json` -> `Manifest List` -> `Manifest File` -> `Parquet`), Field IDs, Hidden Partitioning, Time Travel e Metadata Tables (`.snapshots`, `.partitions`, `.files`).
3. Diagrama ASCII da Arquitetura Medalhão com os nomes exatos das tabelas e arquivos (`data/raw/ecommerce_sales_analytics_5000.csv`, `local.bronze.orders`, `local.silver.orders`, `local.gold.sales_monthly_category` e `local.gold.sales_by_status`).
4. Resumo validado das Etapas 1 a 5 (incluindo a observação técnica da otimização física `operation = append` no primeiro `MERGE INTO` em tabela vazia e a reconciliação exata de `$5.110.891,64` com `diff_vs_silver = 0.0`).
5. Stack tecnológica e árvore real de pastas do repositório.
6. Passo a passo para clonar, configurar a `.venv` e executar `00` a `04` respeitando a proteção de `warehouse_spark/`.
7. Guia de auditoria interativa nos notebooks `01_exploracao_bronze.ipynb`, `02_exploracao_silver.ipynb` e `03_exploracao_gold.ipynb`, destacando a execução obrigatória de `spark.stop()`.
8. Roadmap de evolução (procedures de manutenção do Iceberg, Data Quality, Airflow/Prefect/dbt, DuckDB/Trino, pytest + GitHub Actions e Streamlit/Metabase).
9. Mapeamento Local vs. AWS vs. GCP vs. Azure e alerta arquitetural sobre substituir `HadoopCatalog` por catálogos transacionais (`glue` ou `rest`) em produção sobre Object Storage.
10. Referências técnicas e bibliográficas recomendadas.

Nenhum commit automático foi realizado, conforme solicitado.

## MODELO UTILIZADO

Gemini 4 Carbon
