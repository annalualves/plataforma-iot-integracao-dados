# ADR 0006 — Silver e Gold em Parquet, particionadas por dia, com sobrescrita dinâmica

- **Status:** aceita
- **Data:** 2026-12-08

## Contexto

A Bronze guarda JSON Lines bruto em arquivos pequenos (ADR 0003). Para análise e para o dashboard
é preciso um formato colunar, tipado e sem duplicatas. A entrega "pelo menos uma vez" do Kafka
(ADR 0004) gera sobreposição de lotes na Bronze, e um reprocessamento não pode duplicar dados nas
camadas seguintes.

## Decisão

- **Formato:** Parquet, na Silver e na Gold.
- **Particionamento:** `dt=AAAA-MM-DD` (UTC). A coluna `hora` fica dentro do arquivo, para não
  multiplicar arquivos pequenos.
- **Escrita idempotente:** `spark.sql.sources.partitionOverwriteMode=dynamic` com `mode("overwrite")`.
  Cada execução reescreve só a partição do dia processado; as demais ficam intactas.
- **Silver:**
  - `silver/leituras`: leituras válidas, tipadas (`ts` como timestamp), deduplicadas e
    enriquecidas com o catálogo (`tipo_maquina`, `posicao_na_linha`);
  - `silver/quarentena`: o que falhou na validação, com o `motivo` e o conteúdo original.
- **Deduplicação** em duas etapas: por `(particao, offset)` do Kafka (lote regravado) e por
  `(sensor_id, ts)` (mesma leitura reenviada). **Não** se usa `evento_id`: ele é
  `<sensor_id>:<sequência>` e a sequência recomeça do 1 quando o simulador reinicia, então duas
  leituras diferentes podem ter o mesmo `evento_id` no mesmo dia.
- **Gold:** quatro tabelas agregadas, pensadas para o dashboard e para a Entrega 3:
  `metricas_sensor_hora`, `resumo_linha_hora`, `saude_maquina_dia` e `anomalias_injetadas_hora`.
- **Validação:** a Silver usa a mesma regra do consumidor da Bronze: o schema Spark é gerado a
  partir de `comum/esquema.py`.

## Consequências

- Leitura muito mais rápida e arquivos menores que o JSONL. O Spark lê só as colunas e os dias
  necessários.
- Reprocessar um dia (ou rodar a DAG de novo) dá o mesmo resultado, sem duplicar dados.
- A compactação acontece naturalmente: a Silver grava 2 arquivos por dia, contra centenas de
  arquivos na Bronze.
- Sem transações ACID nem histórico de versões. Se dois jobs gravarem o mesmo dia ao mesmo
  tempo, o resultado é indefinido. Isso é evitado na DAG com `max_active_runs=1`.
- Se um dia reprocessado não tiver nenhuma leitura válida, a partição antiga não é apagada
  (a sobrescrita dinâmica só substitui as partições que recebem dados).

## Alternativas consideradas

- **Delta Lake ou Apache Iceberg:** dariam ACID, `MERGE` e time travel, mas exigem jars e
  configuração extras no Spark e no leitor do dashboard. Para um único escritor por dia, a
  sobrescrita dinâmica de partição resolve a idempotência. Fica como evolução.
- **Particionar também por hora:** com ~180 mil leituras por dia, geraria arquivos pequenos
  demais.
