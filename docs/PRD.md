# PRD — Data Lakehouse de vendas

## Objetivo

Construir um lakehouse local para ingestão, tratamento e análise reprodutível dos dados de vendas, com tabelas Apache Iceberg nas camadas Bronze, Silver e Gold.

## Fonte de dados

- Arquivos de entrada: `data/raw/`.
- Formato inicial: CSV de vendas.
- A ingestão deve preservar os dados de origem na Bronze e registrar metadados operacionais, como origem e data de ingestão.

## Regras de qualidade — Silver

- Deduplicar registros pela chave de negócio definida para a entidade; em conflitos, manter a versão mais recente conforme o timestamp disponível.
- Tratar nulos em campos obrigatórios: rejeitar ou encaminhar registros sem chave de negócio para uma saída de erro; aplicar valores padrão somente quando definidos pelo domínio.
- Normalizar tipos, datas, identificadores e valores monetários antes da publicação.
- Validar unicidade da chave, presença dos campos obrigatórios e consistência dos valores numéricos.

## Entregáveis — Gold

- Fato de vendas pronta para consulta analítica.
- Agregações por período, produto e demais dimensões disponíveis na fonte.
- Indicadores de receita, quantidade vendida, ticket médio e evolução temporal.
- Tabelas Iceberg documentadas para consumo por consultas Spark.
