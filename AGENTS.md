# Regras para agentes de código

## Stack obrigatória

- Python executado a partir de `.venv`.
- PySpark `3.5.3`.
- Apache Iceberg `1.7.1`.
- Catálogo local Hadoop apontando para o warehouse `warehouse_spark`.

## Arquitetura de dados

O projeto segue a arquitetura Medalhão:

- `bronze`: ingestão fiel dos arquivos de `data/raw/`, preservando o conteúdo de origem e metadados de ingestão.
- `silver`: dados conformados, deduplicados, com nulos tratados e schema validado.
- `gold`: tabelas e agregações prontas para consumo analítico.

Fluxos entre camadas devem ser implementados com Spark e tabelas Iceberg. Não criar atalhos que leiam ou escrevam diretamente no filesystem do warehouse.

## Regras de execução

- Sempre criar a sessão Spark usando `get_spark_session` em `src/spark_session.py`.
- Executar scripts e testes com o interpretador da `.venv`; não assumir o Python global.
- Manter configurações de catálogo, namespace e tabelas explícitas no código ou na documentação técnica.
- Validar schema, contagem de registros e qualidade da camada resultante antes de considerar uma etapa concluída.

## Proteção do warehouse

É proibido manipular manualmente qualquer arquivo dentro de `warehouse_spark/`: não editar, mover, renomear, apagar, copiar ou criar arquivos nesse diretório. Toda leitura e escrita deve passar pelo Spark/Iceberg, usando operações de tabela, SQL ou APIs oficiais.

## Governança de prompts

Cada prompt utilizado para construir ou alterar o projeto deve ser registrado em um arquivo Markdown dentro de `docs/prompts/`. Cada registro deve conter exatamente estas seções:

```md
# Etapa N — Título

## PROMPT

Texto integral do prompt utilizado.

## RESPOSTA GERADA PELA IA

Registro da resposta entregue pela IA para aquele prompt.
```

O registro deve ser criado junto com a etapa correspondente e não deve omitir decisões técnicas relevantes.

## MODELO UTILIZADO

Informe qual foi o modelo utilizado para gerar a resposta ao prompt.
