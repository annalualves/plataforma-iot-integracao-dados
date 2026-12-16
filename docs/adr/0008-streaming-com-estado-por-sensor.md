# ADR 0008 — Spark Structured Streaming com estado por sensor para os alertas

- **Status:** aceita
- **Data:** 2026-12-16

## Contexto

A Entrega 3 pede detecção de anomalias em tempo real, com alertas. O simulador injeta quatro
tipos de anomalia (`pico`, `travado`, `deriva`, `ausente`) e marca cada leitura com
`anomalia_injetada`, que serve de gabarito. Três dos quatro tipos dependem do histórico do
sensor: "travado" é o mesmo valor repetido, "deriva" é uma subida regular e "ausente" é a
falta de leituras. Uma regra que olha uma leitura por vez não detecta esses casos.

O ambiente continua limitado a ~4 GB por grupo de serviços (ADR 0005), e o Spark já é a
ferramenta do pipeline em lote (ADR 0007).

## Decisão

- **Job Spark Structured Streaming** (`app/spark/streaming_alertas.py`), lendo o tópico
  `sensores.leituras` com o conector Kafka do Spark (jars baixados no build da imagem
  `pipeline`). Roda no perfil `streaming`, com `local[2]`, driver de 640 MB e micro-lotes de
  5 s.
- **Estado por sensor com `applyInPandasWithState`**: cada sensor guarda as últimas 20
  leituras, o contador de repetições, o horário da última leitura e os alertas em aberto, em
  JSON. As regras ficam em Python puro (`app/streaming/regras.py`), sem Spark, e são testadas
  isoladamente.
- **Regras calibradas no simulador**, cujo ruído normal é de ~0,5 desvio:
  - `pico`: valor ≥ limite de erro **e** ≥ 4 desvios acima da média das 5 leituras anteriores;
  - `travado`: 8 leituras iguais seguidas;
  - `deriva`: 10 leituras subindo sempre, subida total ≥ 1 desvio e incrementos regulares
    (coeficiente de variação ≤ 0,5), o que separa desgaste de uma volta natural à média;
  - `ausente`: mais de 8 s sem leitura.
  Um alerta em aberto não se repete; ele fecha quando a condição some.
- **Timeout por tempo de evento** para `ausente`: marca d'água de 5 s e
  `GroupStateTimeout.EventTimeTimeout`. O sensor só é dado como ausente quando as leituras dos
  outros sensores avançam 8 s além da última dele. Assim, parar o simulador inteiro ou
  reprocessar dados antigos não gera alertas falsos.
- **Segunda consulta**: contagem de leituras por linha, status e minuto (janela de 1 min,
  marca d'água de 30 s), gravada no Redis.
- **Saídas, em `foreachBatch`:**
  - tópico Kafka `alertas.anomalias`, chave = sensor (para outros consumidores);
  - Redis: `alertas:recentes` (sorted set) e `alerta:<sensor>:<anomalia>` (hash, TTL 1 h), lidos pela API;
  - Cassandra: `iot.alertas_por_linha` (histórico, TTL 90 dias);
  - RustFS: `bronze/alertas/dt=.../*.jsonl`, em blocos de 1 min, para a avaliação em lote. O
    bloco em formação fica numa lista do Redis e sobrevive a uma reinicialização do job.
- **Checkpoint** num volume nomeado (`streaming-checkpoints`): o job retoma de onde parou, com
  o estado dos sensores.
- **Avaliação contra o gabarito** (`app/spark/avaliar_alertas.py`, tarefa da DAG): agrupa as
  leituras da Silver em episódios de anomalia e calcula, por tipo, recall, precisão e atraso
  mediano. O resultado vai para `gold/avaliacao_alertas`.

## Consequências

- Os quatro tipos são detectados. Na calibração (2 sementes × 1 h × 50 sensores), o recall
  ficou entre 98,5% e 100% e a precisão entre 99,9% e 100%. Rodando na plataforma, com
  reinicializações no meio, a avaliação mediu recall de 82% a 93% e precisão de 94% a 100%,
  acima da meta de 80%.
- Uma anomalia forçada aparece na API em ~4 s (pico), ~10 s (travado), ~15 s (deriva) e
  ~20 s (ausente). É o tempo da própria regra (8–10 leituras) mais o micro-lote.
- A entrega é *at-least-once*: se um micro-lote falhar depois de gravar e antes do checkpoint,
  ele é refeito e o alerta pode sair duas vezes. A avaliação descarta duplicados, e o Redis e
  o Cassandra sobrescrevem pela chave.
- `ingestao` + `streaming` usam ~3 GB medidos (`docker stats`). O streaming sozinho fica perto
  de 1,1 GB, com limite de 1,4 GB.
- O `applyInPandasWithState` exige que a função de estado seja importável pelos workers
  Python. Por isso o job se importa pelo nome do módulo (`spark.streaming_alertas`) no
  `__main__`.

## Alternativas consideradas

- **Consumidor Python com `confluent_kafka` e estado em dicionário:** mais simples e leve,
  mas sem checkpoint, sem janelas nem marca d'água, e fora do que a disciplina pede (Spark).
- **Kafka Streams / Flink:** ferramentas certas para estado, mas uma JVM a mais e uma
  linguagem fora do resto do projeto.
- **`mapGroupsWithState` em Scala:** sem o custo do pandas, mas o projeto é todo em Python.
- **Timeout por tempo de processamento:** mais simples, mas alerta "ausente" em todos os
  sensores quando o simulador para ou quando o job reprocessa um atraso.
