# Proposta: Schema Evolution & Time Travel

## Objetivo

Evoluir `local.bronze.orders` com a coluna nullable `order_status`, carregar um Lote 2 com atualizações e novos pedidos e demonstrar que o snapshot original de 5.000 linhas permanece consultável por Time Travel.

## Escopo

- Capturar o primeiro `snapshot_id` antes da alteração.
- Adicionar `order_status STRING` via Spark SQL.
- Anexar quatro registros compatíveis com o schema evoluído.
- Validar schema, cardinalidade, dados do lote, histórico de snapshots e consulta `VERSION AS OF`.

## Fora de escopo

- Upsert ou deduplicação física dos registros existentes; o Lote 2 será anexado conforme o requisito.
- Alterações manuais no warehouse.
- Implementação das camadas Silver ou Gold.
