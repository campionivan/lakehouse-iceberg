# Etapa 1 — Setup do Ambiente e Catálogo

## PROMPT

Crie a estrutura de documentação e governança para agentes deste repositório de Data Lakehouse com PySpark e Apache Iceberg:

1. Crie o arquivo `AGENTS.md` na raiz contendo as regras do projeto para agentes de código:
   - Stack obrigatória: Python, PySpark 3.5.3, Apache Iceberg 1.7.1, catálogo local Hadoop (`warehouse_spark`).
   - Arquitetura Medalhão nas camadas `bronze`, `silver` e `gold`.
   - Regra estrita: nunca manipular arquivos dentro de `warehouse_spark/` manualmente; toda leitura/escrita deve passar pelo Spark/Iceberg.
   - Sempre usar a função `get_spark_session` de `src/spark_session.py` e rodar scripts usando `.venv`.
   - Registrar cada prompt utilizado e resposta da IA gerada em um arquivo .md com a estrutura `PROMPT`: registrar o prompt, `RESPOSTA GERADA PELA IA`: registro da resposta que a IA entregou para aquele prompt

2. Crie a pasta `docs/` com três arquivos enxutos e objetivos em Markdown:
   - `docs/PRD.md`: Objetivo do produto de dados, fontes (`data/raw/`), regras de qualidade na Silver (deduplicação, tratamento de nulos) e entregáveis analíticos na Gold.
   - `docs/SPEC.md`: Especificação técnica contendo o fluxo Bronze -> Silver -> Gold, estratégia de Hidden Partitioning, uso de MERGE INTO para upserts ACID, Time Travel e rotinas de manutenção (`rewrite_data_files` e `expire_snapshots`).
   - `docs/prompts/prompt-00x-breve-descrição`: Uma pasta que vai registrar todos os prompts utilizados para construir cada fase do projeto, já preenchendo a Etapa 1 (Setup do Ambiente e Catálogo).

Mantenha os textos técnicos, diretos e sem preenchimento genérico.

@/Users/mac/www/lakehouse-iceberg/.gitignore

## RESPOSTA GERADA PELA IA

Foram criados:

- `AGENTS.md` na raiz, com stack obrigatória, arquitetura Bronze/Silver/Gold, regras de execução, proteção estrita de `warehouse_spark/` e formato obrigatório para registros de prompts.
- `docs/PRD.md`, com objetivo do produto, fonte `data/raw/`, controles de qualidade na Silver e entregáveis da Gold.
- `docs/SPEC.md`, com fluxo Bronze → Silver → Gold, Hidden Partitioning, `MERGE INTO`, Time Travel e manutenção com `rewrite_data_files` e `expire_snapshots`.
- `docs/prompts/prompt-001-setup-do-ambiente-e-catalogo.md`, com o prompt e o registro desta resposta.
