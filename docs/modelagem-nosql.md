# Modelagem NoSQL

A plataforma usa **persistência poliglota**: cada banco guarda o tipo de dado que ele atende
melhor. A escolha partiu das perguntas que o sistema precisa responder.

## Padrões de acesso

| # | Pergunta | Frequência | Banco |
|---|---|---|---|
| 1 | Qual a configuração da máquina X e dos seus sensores? | baixa, leitura | MongoDB |
| 2 | Quais máquinas usam a peça P? | baixa, leitura | MongoDB / Neo4j |
| 3 | Quais as leituras do sensor S no dia D? | alta, escrita contínua | Cassandra |
| 4 | O que a máquina X mediu no dia D? | média | Cassandra |
| 5 | Quais leituras saíram do normal na linha L hoje? | média | Cassandra |
| 6 | Qual o último valor do sensor S, agora? | muito alta, baixa latência | Redis |
| 7 | Quais sensores pararam de enviar? | contínua | Redis |
| 8 | Se a peça P falhar, quais máquinas são afetadas em sequência? | baixa, consulta de caminho | Neo4j |
| 9 | Histórico completo para análise e reprocessamento | em lote | RustFS (Bronze) |
| 10 | Quais anomalias foram detectadas nos últimos minutos? | contínua, baixa latência | Redis |
| 11 | Quais alertas a linha L teve no dia D? | média | Cassandra |
| 12 | A detecção está acertando? A qualidade dos dados está boa? | diária | RustFS (Gold) |

As perguntas são respondidas pela API (`app/api/`, ver [ADR 0009](adr/0009-api-da-plataforma.md)):

| Endpoint | Perguntas |
|---|---|
| `GET /maquinas/{id}` | 1 |
| `GET /pecas/{id}/impacto`, `GET /maquinas/{id}/impacto` | 2, 8 |
| `GET /sensores/{id}/leituras?dia=` | 3 |
| `GET /sensores/{id}/ultimo` | 6 |
| `GET /sensores/parados?segundos=` | 7 |
| `GET /alertas/recentes?minutos=` | 10 |
| `GET /alertas?linha=&dia=` | 11 |
| `GET /gold/{tabela}?dia=` | 12 e as tabelas da Gold |

## MongoDB — catálogo de máquinas e sensores

Banco `fabrica`, coleções `linhas`, `maquinas` e `pecas`. Carga em `app/infra/carga_mongo.py`.

```json
{
  "_id": "L1-M02",
  "linha_id": "L1",
  "tipo": "torno_cnc",
  "fabricante": "Romi",
  "ano_fabricacao": 2019,
  "posicao_na_linha": 2,
  "alimenta": ["L1-M03"],
  "sensores": [
    {"sensor_id": "S-L1-M02-TEMP", "tipo": "temperatura", "unidade": "C", "ativo": true,
     "config": {"media_esperada": 54.1, "desvio": 4.0, "intervalo_s": 1,
                "limites": {"warning": 75.0, "error": 85.0}}}
  ],
  "pecas_ids": ["P-001", "P-003"]
}
```

- **Sensores embutidos (embedding):** o sensor não existe sem a máquina, são poucos por máquina (5)
  e são sempre lidos juntos. Um único `find_one` traz tudo.
- **Peças referenciadas:** a mesma peça é usada por várias máquinas e tem dados próprios
  (fornecedor). Embutir duplicaria a peça em cada máquina. A junção, quando necessária, é feita
  com `$lookup`.
- **Índices:** `linha_id`, `sensores.sensor_id` (único) e `pecas_ids`.
- **Fica fora:** as leituras. Um documento por leitura geraria milhões de documentos por dia num
  banco que não foi feito para isso.

## Cassandra — séries temporais das leituras

Keyspace `iot`. Schema em `app/infra/schema_cassandra.cql`.

| Tabela | Chave de partição | Clustering | Atende |
|---|---|---|---|
| `leituras_por_sensor` | `(sensor_id, dia)` | `ts DESC` | pergunta 3 |
| `leituras_por_maquina` | `(maquina_id, dia)` | `ts DESC, sensor_id` | pergunta 4 |
| `leituras_fora_do_normal_por_linha` | `(linha_id, dia)` | `ts DESC, sensor_id` | pergunta 5 |
| `alertas_por_linha` | `(linha_id, dia)` | `ts_inicio DESC, sensor_id, anomalia` | pergunta 11 |

- **Modelagem orientada a consultas:** uma tabela por pergunta. A mesma leitura é gravada em mais de
  uma tabela (desnormalização), para cada consulta ler uma única partição, sem `ALLOW FILTERING`.
- **O dia na chave de partição** limita o tamanho da partição: 86.400 linhas por sensor por dia,
  em vez de uma partição que cresce para sempre.
- **`ts DESC`** faz as leituras mais recentes virem primeiro, o padrão mais comum.
- **TTL** de 30 dias (90 dias para leituras fora do normal e alertas). O histórico completo fica na Bronze.
- **`alertas_por_linha`** é escrita pelo streaming. A chave inclui `sensor_id` e `anomalia`
  porque dois sensores podem ter alerta no mesmo milissegundo; um alerta repetido (micro-lote
  refeito) sobrescreve a mesma linha.
- **TimeWindowCompactionStrategy:** compactação por janelas de tempo, indicada para séries temporais
  com TTL.
- **Escrita idempotente:** um `INSERT` com a mesma chave sobrescreve a linha (upsert). Reprocessar
  um lote não duplica dados.

## Redis — estado atual

Atualizado pelo consumidor a cada lote. Não precisa de schema.

| Chave | Tipo | Conteúdo | Expiração |
|---|---|---|---|
| `sensor:<id>:ultimo` | hash | valor, unidade, status, ts, máquina | 10 min |
| `sensores:ultimo_visto` | sorted set | sensor → horário da última leitura | — |
| `contagem:<linha>:<status>:<AAAAMMDDHHMM>` | string (contador) | leituras por status no minuto | 2 h |
| `metricas:consumidor_bronze` | hash | mensagens, inválidas, lotes | — |
| `alertas:recentes` | sorted set | `sensor\|anomalia` → horário da detecção | — (a API lê só os últimos minutos) |
| `alerta:<sensor>:<anomalia>` | hash | último alerta: início, valor, detalhe, detectado_em | 1 h |
| `alertas:lake:pendentes` | lista | alertas ainda não gravados em `bronze/alertas` | — |
| `streaming:linha:<linha>:<AAAAMMDDHHMM>` | hash | leituras por status no minuto (janela do streaming) | 2 h |
| `metricas:streaming_alertas` | hash | alertas por tipo, lotes com alerta | — |
| `simulador:forcar` | hash | sensor → anomalia a forçar (demonstração) | lido e apagado pelo simulador |

As chaves de alerta são escritas pelo streaming (Entrega 3).

- O hash com expiração faz um sensor parado "sumir" sozinho do estado atual.
- O sorted set ordenado pelo horário permite listar os sensores há mais tempo sem enviar com um
  único `ZRANGE`.
- **Fica fora:** histórico. O Redis guarda só o agora, em memória.
- Os contadores (`INCR`) não são idempotentes: um lote reprocessado conta duas vezes. Eles são
  indicadores operacionais aproximados. O número oficial vem da Bronze e do Cassandra.

## Neo4j — topologia da fábrica

Carga em `app/infra/carga_neo4j.py`.

```
(:Fabrica)-[:TEM_LINHA]->(:Linha)-[:CONTEM]->(:Maquina)-[:POSSUI]->(:Sensor)
(:Maquina)-[:ALIMENTA]->(:Maquina)
(:Maquina)-[:USA_PECA]->(:Peca)
```

- **5 tipos de nó e 5 tipos de relação**, com nomes do domínio: o grafo se lê como uma frase.
- `ALIMENTA` representa o fluxo de material. É por ele que se descobre o impacto de uma falha.
- **Restrições de unicidade** no `id` de cada tipo de nó. A carga usa `MERGE`, então pode ser
  repetida sem duplicar nada.
- **Fica fora:** leituras e configurações detalhadas. O grafo guarda a estrutura.

Consultas principais:

```cypher
// sensores de uma linha
MATCH (:Linha {id: 'L1'})-[:CONTEM]->(m:Maquina)-[:POSSUI]->(s:Sensor)
RETURN m.id AS maquina, collect(s.tipo) AS sensores ORDER BY maquina;

// máquinas impactadas se a peça P-003 falhar, até 3 níveis à frente no fluxo
MATCH (p:Peca {id: 'P-003'})<-[:USA_PECA]-(m:Maquina)
OPTIONAL MATCH (m)-[:ALIMENTA*1..3]->(d:Maquina)
RETURN m.id AS usa_a_peca, collect(DISTINCT d.id) AS impactadas_em_seguida;
```

## RustFS — camada Bronze

Buckets `bronze`, `silver` e `gold` (os dois últimos para a Entrega 2). A Bronze guarda tudo o que
passou pelo Kafka, sem transformação, e é a fonte para reprocessar qualquer outra camada.
Ver [ADR 0002](adr/0002-rustfs-como-object-storage.md) e [ADR 0003](adr/0003-formato-e-particionamento-da-bronze.md).

Desde a Entrega 3, a Bronze também guarda os alertas do streaming em
`bronze/alertas/dt=AAAA-MM-DD/alertas-<epoch_ms>-lote<n>.jsonl`, um arquivo por minuto, com os
mesmos campos do tópico `alertas.anomalias`. É a entrada da avaliação contra o gabarito, que
roda no perfil `pipeline`, sem Kafka nem Cassandra.

## Silver e Gold (Entrega 2)

Parquet no RustFS, particionado por `dt=AAAA-MM-DD` (UTC). Gerados pelos jobs Spark em `app/spark/`.
Ver [ADR 0006](adr/0006-silver-e-gold-em-parquet.md).

### `silver/leituras`

Uma linha por leitura válida, **sem duplicatas** por `(sensor_id, ts)`.

| Coluna | Tipo | Origem |
|---|---|---|
| `evento_id`, `sensor_id`, `maquina_id`, `linha_id`, `setor`, `tipo`, `unidade`, `status` | string | mensagem |
| `valor` | double | mensagem |
| `ts` | timestamp (UTC) | mensagem, convertido de ISO 8601 |
| `hora` | int | derivado de `ts` |
| `anomalia_injetada` | string | mensagem (gabarito) |
| `versao_schema` | int | mensagem |
| `tipo_maquina`, `posicao_na_linha` | string, int | catálogo (`fabrica.json`) |
| `kafka_particao`, `kafka_offset`, `ingestao_ts` | int, long, timestamp | metadados da Bronze (linhagem) |
| `dt` | partição | dia da leitura |

### `silver/quarentena`

Registros que falharam na validação: `motivo`, `conteudo` (texto original ou o JSON lido),
`kafka_particao`, `kafka_offset`, `ingestao_ts`, `dt`.

### Gold

| Tabela | Granularidade | Principais colunas | Atende |
|---|---|---|---|
| `metricas_sensor_hora` | sensor × hora | `valor_min/medio/max`, `desvio_padrao`, `leituras`, `n_warning`, `n_error`, `disponibilidade` | evolução de cada sensor, sensores com falha de envio |
| `resumo_linha_hora` | linha × hora | `leituras`, `n_ok/warning/error`, `pct_ok/warning/error`, `sensores_ativos` | visão operacional por linha |
| `saude_maquina_dia` | máquina × dia | `leituras`, `n_fora_do_normal`, `pct_fora_do_normal`, `pior_status`, `ranking` | quais máquinas precisam de atenção |
| `anomalias_injetadas_hora` | linha × hora × tipo | `leituras`, `sensores` | gabarito para avaliar a detecção (Entrega 3) |
| `avaliacao_alertas` | dia × tipo de anomalia | `episodios`, `detectados`, `recall`, `alertas`, `alertas_corretos`, `precisao`, `atraso_mediano_s`, `periodo_inicio/fim` | a detecção está acertando? (Entrega 3) |
| `qualidade_dados` | dia × checagem | `checagem`, `resultado` (ok/aviso/falha), `severidade`, `valor`, `limite`, `detalhe` | a Silver do dia está boa? (Entrega 3) |

`disponibilidade` = leituras do sensor na hora ÷ rodadas do simulador na hora (número de `ts`
distintos). Um sensor com anomalia `ausente` fica abaixo de 1.
