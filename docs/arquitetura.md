# Arquitetura

## Cenário

Uma fábrica com duas linhas de produção (L1 Usinagem, L2 Montagem), cinco máquinas por linha e
cinco sensores por máquina, total de 50 sensores. Cada sensor envia uma leitura por segundo:
cerca de 4,3 milhões de leituras por dia.

A fábrica está descrita em `app/catalogo/fabrica.json`, gerado com semente fixa por
`app/catalogo/gerar_catalogo.py`. O fim da linha L1 (L1-M05) alimenta o início da linha L2 (L2-M01).

## Visão geral

```mermaid
flowchart LR
    subgraph Fonte
        CAT["fabrica.json"] --> SIM["Simulador<br/>50 sensores, 1 leitura/s<br/>anomalias injetadas"]
    end
    subgraph Ingestão
        SIM -->|"chave = sensor_id"| K[("Kafka<br/>sensores.leituras<br/>3 partições")]
        K --> C["Consumidor Bronze<br/>lotes de 60 s ou 2000 msgs<br/>commit manual"]
    end
    subgraph Armazenamento
        C -->|"1. JSONL bruto"| B[("RustFS / S3<br/>bronze · silver · gold")]
        C -->|"2. séries temporais"| CA[(Cassandra)]
        C -->|"3. estado atual"| R[(Redis)]
        CAT --> CG["Carga do catálogo"]
        CG --> M[("MongoDB<br/>máquinas e sensores")]
        CG --> N[("Neo4j<br/>topologia")]
    end
    subgraph "Pipeline (Entrega 2)"
        AF["Airflow<br/>DAG pipeline_medalhao"] --> SP["Spark local<br/>bronze_para_silver<br/>silver_para_gold"]
        B --> SP
        SP -->|"Parquet"| SG[("RustFS<br/>silver · gold")]
        SG --> PN["Painel Streamlit"]
    end
    subgraph "Streaming (Entrega 3)"
        K --> ST["Spark Structured Streaming<br/>estado por sensor<br/>micro-lotes de 5 s"]
        ST -->|"alertas.anomalias"| K2[("Kafka")]
        ST -->|"alertas recentes"| R
        ST -->|"histórico"| CA
        ST -->|"bronze/alertas"| B
    end
    subgraph "Consumo (Entrega 3)"
        API["API FastAPI<br/>:8000"]
        R --> API
        CA --> API
        M --> API
        N --> API
        SG --> API
        API --> PN
    end
```

## Fluxo de uma leitura

1. O **simulador** gera a leitura e publica no Kafka com chave `sensor_id`. Com a mesma chave,
   todas as leituras de um sensor vão para a mesma partição e mantêm a ordem.
2. O **consumidor** acumula mensagens até 2000 ou 60 segundos e então:
   1. grava o lote **bruto** na Bronze, em JSONL, particionado por dia e hora da leitura;
   2. grava as leituras válidas em três tabelas do Cassandra;
   3. atualiza no Redis o último valor de cada sensor e os contadores por minuto;
   4. confirma os offsets no Kafka.
3. Se o consumidor falhar antes do passo 4, o lote é lido de novo. Isso não gera duplicatas na
   Bronze (o nome do arquivo depende só da partição e dos offsets) nem no Cassandra (upsert
   pela chave primária). Ver [ADR 0004](adr/0004-kafka-como-barramento-de-ingestao.md).

## Mensagem no Kafka (contrato)

```json
{
  "versao_schema": 1,
  "evento_id": "S-L1-M02-TEMP:1532",
  "sensor_id": "S-L1-M02-TEMP",
  "maquina_id": "L1-M02",
  "linha_id": "L1",
  "setor": "A",
  "tipo": "temperatura",
  "valor": 57.214,
  "unidade": "C",
  "status": "ok",
  "ts": "2026-11-24T13:15:02.123Z",
  "anomalia_injetada": null
}
```

- `status`: `ok`, `warning` ou `error`, calculado a partir dos limites de cada tipo de sensor.
- `anomalia_injetada`: `pico`, `travado`, `deriva` ou `null`. É o gabarito para avaliar a detecção de
  anomalias na Entrega 3. A anomalia `ausente` não gera mensagem: aparece como leituras faltando.
- O contrato está validado em `app/comum/esquema.py`.

## Registro na Bronze

Caminho: `bronze/sensores/leituras/dt=2026-11-24/hora=13/p1-000000004000-000000005999.jsonl`

```json
{
  "dado": { "...mensagem original..." },
  "_kafka": {"topico": "sensores.leituras", "particao": 1, "offset": 4000, "chave": "S-L1-M02-TEMP", "ts_ms": 1795…},
  "_ingestao_ts": "2026-11-24T13:16:00.004+00:00",
  "_particionado_por": "evento"
}
```

Uma mensagem que não é JSON válido também é guardada, em `bruto`, com o motivo em `_erro_parse`.
A Bronze nunca descarta dados. Ver [ADR 0003](adr/0003-formato-e-particionamento-da-bronze.md).

## Pipeline em lote (Entrega 2)

```mermaid
flowchart LR
    A["aguardar_bronze"] --> B["bronze_para_silver<br/>(Spark)"] --> C["verificar_silver"] --> D["silver_para_gold<br/>(Spark)"] --> E["verificar_gold"]
```

A DAG `pipeline_medalhao` (`dags/pipeline_medalhao.py`) roda de hora em hora e reprocessa o dia
corrente (UTC). Também pode ser disparada à mão com `{"dt": "AAAA-MM-DD"}` para outro dia.

1. **aguardar_bronze** confere se há arquivos em `bronze/sensores/leituras/dt=<dia>/`.
2. **bronze_para_silver** lê o JSONL do dia com schema explícito e separa válidas de inválidas
   (inválidas vão para `silver/quarentena`). Depois deduplica por `(particao, offset)` e por
   `(sensor_id, ts)`, enriquece com o catálogo e grava `silver/leituras` em Parquet.
3. **verificar_silver** falha se a partição estiver vazia, se houver duplicatas, nulos em
   campos obrigatórios ou status inválido.
4. **silver_para_gold** grava as quatro tabelas da Gold.
5. **verificar_gold** falha se alguma tabela essencial estiver vazia ou se a disponibilidade
   sair de [0, 1].

Os jobs reescrevem só a partição do dia processado (sobrescrita dinâmica). Rodar de novo dá o
mesmo resultado. O Spark roda em modo local dentro do container do Airflow
([ADR 0007](adr/0007-airflow-com-spark-local.md)). As tabelas estão descritas em
[modelagem-nosql.md](modelagem-nosql.md#silver-e-gold-entrega-2).

O painel (`app/painel/painel.py`) lê a Gold com pyarrow, sem Spark.

Na Entrega 3, a DAG ganhou duas tarefas:

```mermaid
flowchart LR
    C["verificar_silver"] --> Q["verificar_qualidade"]
    E["verificar_gold"] --> F["avaliar_alertas<br/>(Spark)"]
```

6. **verificar_qualidade** gera o relatório de qualidade da Silver (completude ≥ 90%,
   unicidade, faixa física por tipo, integridade com o catálogo, coerência do status,
   quarentena ≤ 1% e, no dia corrente, atualidade < 2 h) em `gold/qualidade_dados`. Falha se
   alguma checagem de severidade "erro" falhar.
7. **avaliar_alertas** compara os alertas do streaming (`bronze/alertas`) com o gabarito da
   Silver e grava recall, precisão e atraso por tipo em `gold/avaliacao_alertas`. Sem alertas
   no dia (perfil `streaming` desligado), termina sem erro.

## Streaming de alertas (Entrega 3)

```mermaid
flowchart LR
    K[("Kafka<br/>sensores.leituras")] --> P["parse e validação<br/>(mesmas regras da Silver)"]
    P --> E["applyInPandasWithState<br/>por sensor_id<br/>timeout por tempo de evento"]
    P --> J["janela de 1 min<br/>por linha e status"]
    E --> FA["foreachBatch"]
    FA --> KA[("Kafka<br/>alertas.anomalias")]
    FA --> RA[("Redis<br/>alertas:recentes")]
    FA --> CA[("Cassandra<br/>alertas_por_linha")]
    FA --> BA[("RustFS<br/>bronze/alertas")]
    J --> RJ[("Redis<br/>streaming:linha:*")]
```

O job `app/spark/streaming_alertas.py` roda no perfil `streaming`, ao lado da `ingestao`. Ele lê
o mesmo tópico que o consumidor da Bronze, com outro grupo de consumo, então um não atrasa o
outro.

1. Cada mensagem é validada com o mesmo schema e as mesmas regras da Silver. Mensagens
   inválidas são descartadas aqui (a quarentena é feita no lote).
2. As leituras são agrupadas por `sensor_id`. Para cada sensor, o estado guarda as últimas
   leituras e os alertas em aberto, e as regras de `app/streaming/regras.py` decidem se há
   anomalia:

   | Anomalia | Regra |
   |---|---|
   | `pico` | valor ≥ limite de erro e ≥ 4 desvios acima da média das 5 leituras anteriores |
   | `travado` | 8 leituras iguais seguidas |
   | `deriva` | 10 leituras subindo, subida ≥ 1 desvio, incrementos regulares (CV ≤ 0,5) |
   | `ausente` | mais de 8 s sem leitura, pelo tempo dos eventos (marca d'água de 5 s) |

3. Um alerta aberto não se repete até a condição sumir.
4. Cada micro-lote grava os alertas no Kafka, no Redis, no Cassandra e (a cada minuto) no
   RustFS. Uma segunda consulta conta as leituras por linha, status e minuto no Redis.
5. O checkpoint (volume `streaming-checkpoints`) guarda os offsets e o estado dos sensores: o
   job retoma de onde parou.

A [ADR 0008](adr/0008-streaming-com-estado-por-sensor.md) registra as decisões e as
alternativas.

## API (Entrega 3)

`app/api/` expõe os dados por HTTP (FastAPI, porta 8000, documentação em `/docs`). Cada rota
lê o banco que atende àquele padrão de acesso. Um banco fora do ar dá 503 com o perfil a subir;
um id fora do catálogo dá 404. Ver a [ADR 0009](adr/0009-api-da-plataforma.md) e a lista de
endpoints em [modelagem-nosql.md](modelagem-nosql.md#padrões-de-acesso).

A página "Alertas" do painel (`app/painel/pages/1_Alertas.py`) consome só a API.

## Serviços e portas

| Serviço | Perfil | Porta(s) | Limite de memória |
|---|---|---|---|
| rustfs | ingestao | 9000 (S3), 9001 (console) | 384 MB |
| kafka | ingestao | 29092 (acesso externo) | 900 MB |
| cassandra | ingestao | 9042 | 1,2 GB |
| redis | ingestao | 6379 | 128 MB |
| kafka-console | ingestao | 8080 | 192 MB |
| init, simulador, consumidor | ingestao | — | 192 a 256 MB |
| mongo | catalogo | 27017 | 512 MB |
| neo4j | catalogo | 7474, 7687 | 900 MB |
| mongo-express | catalogo | 8081 | 128 MB |
| carga-catalogo | catalogo | — | 192 MB |
| airflow (com Spark local) | pipeline | 8082 | 2,5 GB |
| airflow-db (PostgreSQL) | pipeline | — | 256 MB |
| painel (Streamlit) | painel | 8501 | 384 MB |
| api (FastAPI) | ingestao, catalogo | 8000 | 256 MB |
| streaming (Spark Structured Streaming) | streaming | — | 1,4 GB |

O `rustfs` faz parte dos perfis `ingestao`, `pipeline` e `painel`. O perfil `streaming` sobe
junto com o `ingestao` (precisa do Kafka, do Redis, do Cassandra e do RustFS). Medido com
`docker stats`, `ingestao` + `streaming` + API usam ~3 GB.

Ver [ADR 0005](adr/0005-perfis-e-limites-de-memoria.md).

## Observabilidade

- Todos os serviços Python escrevem **logs estruturados em JSON** (`app/comum/log.py`), com campos
  como `mensagens`, `validas`, `invalidas`, `duracao_ms` e offsets por partição.
- O consumidor mantém **métricas** no Redis (`metricas:consumidor_bronze`): mensagens, inválidas e lotes.
- O Redis registra quando cada sensor foi visto pela última vez (`sensores:ultimo_visto`).
- O streaming registra em JSON cada micro-lote com alertas (quantidade por tipo) e, a cada
  minuto, o progresso das consultas (linhas por segundo, duração do lote, marca d'água). Também
  mantém contadores em `metricas:streaming_alertas` no Redis.
- `GET /saude` na API mostra quais bancos respondem.
- A qualidade dos dados e a qualidade da detecção ficam registradas por dia na Gold
  (`qualidade_dados`, `avaliacao_alertas`) e aparecem no painel.
- Os jobs Spark e as verificações registram em JSON as contagens de cada etapa (lidas da Bronze,
  válidas, quarentena, duplicatas removidas, linhas por tabela da Gold). Esses logs aparecem nas
  tarefas da DAG, na interface do Airflow.
