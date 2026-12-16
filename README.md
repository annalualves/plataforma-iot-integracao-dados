# Plataforma IoT — Integração de Dados II

Projeto integrador da disciplina Integração de Dados II (PUC Minas, Prof. Ricardo Carlini Sperandio).

Uma fábrica simulada com 2 linhas de produção, 10 máquinas e 50 sensores envia leituras
(temperatura, vibração, pressão, umidade e corrente) a cada segundo. A plataforma recebe essas
leituras, guarda o dado bruto na camada **Bronze** e distribui cada tipo de informação para o banco
NoSQL mais adequado.

- **Entrega 1 — Fundação:** infraestrutura Docker, simulador de sensores, modelagem NoSQL e
  ingestão para a camada Bronze.
- **Entrega 2 — Pipeline:** jobs Spark Bronze → Silver → Gold, DAG do Airflow versionada em
  `dags/` e dashboard Streamlit sobre a Gold. [Evidências](#evidências-da-entrega-2).
- **Entrega 3 — Integração final** (este estado do repositório): streaming com Spark Structured
  Streaming que detecta anomalias e emite alertas, API da plataforma (FastAPI), avaliação dos
  alertas contra o gabarito do simulador, relatório de qualidade dos dados e testes ponta a ponta.
  [Como rodar](#4-ligar-o-streaming-de-alertas-e-a-api).

```mermaid
flowchart LR
    CAT["fabrica.json<br/>(catálogo)"] --> SIM[Simulador de sensores]
    SIM -->|"tópico sensores.leituras"| K[(Kafka)]
    K --> C[Consumidor Bronze]
    C -->|"JSONL bruto"| B[("RustFS<br/>bucket bronze")]
    C -->|"séries temporais"| CA[(Cassandra)]
    C -->|"último valor e contadores"| R[(Redis)]
    CAT --> CG[Carga do catálogo]
    CG -->|"máquinas e sensores"| M[(MongoDB)]
    CG -->|"topologia da fábrica"| N[(Neo4j)]
    AF["Airflow<br/>DAG pipeline_medalhao"] -->|"spark-submit"| SP["Spark<br/>Bronze → Silver → Gold"]
    B --> SP
    SP -->|"Parquet"| SG[("RustFS<br/>silver · gold")]
    K --> ST["Spark Structured Streaming<br/>alertas de anomalia"]
    ST -->|"tópico alertas.anomalias"| K
    ST -->|"alertas recentes"| R
    ST -->|"histórico de alertas"| CA
    R & CA & M & N & SG --> API["API FastAPI"]
    SG --> PN["Painel Streamlit"]
    API --> PN
```

Detalhes em [docs/arquitetura.md](docs/arquitetura.md), modelagem em
[docs/modelagem-nosql.md](docs/modelagem-nosql.md) e decisões em [docs/adr/](docs/adr/).

## O que é preciso ter instalado

- **Docker Desktop** (com WSL 2) aberto e rodando
- **Git**

Todo o resto (Python, bancos, Kafka) roda dentro do Docker.

## Por que o projeto sobe em grupos

O ambiente completo não cabe em 8 GB de RAM. Por isso os serviços estão em **perfis**:

| Perfil | Serviços | Memória aproximada |
|---|---|---|
| `ingestao` | RustFS, Kafka, Cassandra, Redis, console do Kafka, simulador, consumidor | ~2,5 a 3 GB |
| `catalogo` | MongoDB, Neo4j, Mongo Express, carga do catálogo | ~1,5 GB |
| `pipeline` | RustFS, Airflow (com Spark local), PostgreSQL do Airflow | ~1,5 GB parado, ~2,2 GB rodando um job |
| `painel` | RustFS, dashboard Streamlit | ~0,4 GB |
| `streaming` | job Spark de alertas (sobe **junto** com `ingestao`) | +1,1 GB (medido: `ingestao` + `streaming` ≈ 3 GB) |

A API (porta 8000) sobe com `ingestao` e com `catalogo`. Ela responde com o que estiver no ar e
devolve 503 para os bancos de outro perfil.

**Num PC de 8 GB, suba um perfil de cada vez.** Feche navegadores com muitas abas enquanto o
ambiente roda. Com 16 GB, `ingestao` + `pipeline` + `painel` rodam juntos.

O RustFS faz parte de `ingestao`, `pipeline` e `painel`, porque todos leem ou gravam no data lake.

## Passo a passo

Todos os comandos são no **PowerShell**, dentro da pasta do projeto:

```powershell
cd "C:\Users\annal\Integração de dados\plataforma-iot"
```

### 1. Construir as imagens (só na primeira vez, ou quando o código mudar)

```powershell
docker compose --profile ingestao --profile pipeline build simulador airflow
```

São duas imagens: `plataforma-iot-app` (Python da ingestão, das cargas, da API e do painel) e
`plataforma-iot-pipeline` (Airflow + Java + PySpark + conector Kafka do Spark, ~3 GB), usada também
pelo streaming. A primeira construção leva alguns minutos.

### 2. Subir a ingestão

```powershell
docker compose --profile ingestao up -d
```

O Cassandra demora de 1 a 3 minutos para ficar pronto. Acompanhe com:

```powershell
docker compose --profile ingestao ps
```

Quando o serviço `init` aparecer como **Exited (0)** e `simulador` e `consumidor` como **Up**, está tudo funcionando.

### 3. Ver os dados chegando

```powershell
docker compose logs -f consumidor        # Ctrl+C para sair (o serviço continua rodando)
```

A cada 60 segundos aparece uma linha `"msg": "lote gravado"`. Depois de 1 ou 2 lotes:

```powershell
docker compose run --rm ferramentas python -m consultas.verificar_bronze
docker compose run --rm ferramentas python -m consultas.consultas_exemplo --banco cassandra
docker compose run --rm ferramentas python -m consultas.consultas_exemplo --banco redis
```

Telas no navegador:

| Endereço | O que é | Login |
|---|---|---|
| http://localhost:9001 | Console do RustFS (arquivos da Bronze) | `rustfsadmin` / `rustfsadmin123` |
| http://localhost:8080 | Console do Kafka (tópico e mensagens) | — |

### 4. Ligar o streaming de alertas e a API

Com a ingestão no ar:

```powershell
docker compose --profile ingestao --profile streaming up -d
```

O job `streaming` leva cerca de 30 segundos para começar. Ele lê o Kafka em micro-lotes de 5 s,
guarda o estado de cada sensor e detecta quatro tipos de anomalia: **pico**, **travado**,
**deriva** e **ausente** (regras em [docs/arquitetura.md](docs/arquitetura.md#streaming-de-alertas-entrega-3)).
Cada alerta vai para o tópico `alertas.anomalias`, o Redis, o Cassandra e a Bronze.

```powershell
docker compose logs -f streaming                     # "alertas gravados" a cada lote com alerta
```

O simulador sorteia anomalias o tempo todo, então os alertas aparecem sozinhos. Para forçar um
de cada tipo e medir quanto tempo cada um leva para aparecer na API:

```powershell
docker compose run --rm ferramentas python -m simulador.forcar_anomalia --tipo todos --esperar
```

```
pedido enviado: pico     em S-L2-M03-TEMP
...
  pico     S-L2-M03-TEMP    detectado em 4.4 s
  travado  S-L2-M03-VIBR    detectado em 9.4 s
  deriva   S-L2-M03-PRES    detectado em 14.5 s
  ausente  S-L2-M03-UMID    detectado em 19.6 s
```

A API fica em http://localhost:8000/docs, com todos os endpoints testáveis pelo navegador.
Alguns exemplos:

| Endpoint | O que responde |
|---|---|
| `GET /saude` | quais bancos estão no ar |
| `GET /alertas/recentes?minutos=5` | alertas dos últimos minutos (Redis) |
| `GET /alertas?linha=L1` | alertas da linha no dia (Cassandra) |
| `GET /sensores/S-L1-M01-TEMP/ultimo` | último valor do sensor (Redis) |
| `GET /sensores/S-L1-M01-TEMP/leituras?limite=100` | leituras do dia (Cassandra) |
| `GET /maquinas/L1-M01`, `GET /pecas/P-001/impacto` | catálogo e impacto (perfil `catalogo`) |
| `GET /gold/avaliacao_alertas` | recall e precisão da detecção (depois da DAG) |

### 5. Trocar para o catálogo

```powershell
docker compose --profile ingestao stop
docker compose --profile catalogo up -d
```

O serviço `carga-catalogo` carrega o MongoDB e o Neo4j e termina sozinho (cerca de 1 minuto). Depois:

```powershell
docker compose run --rm ferramentas python -m consultas.consultas_exemplo --banco mongo
docker compose run --rm ferramentas python -m consultas.consultas_exemplo --banco neo4j
```

| Endereço | O que é | Login |
|---|---|---|
| http://localhost:7474 | Neo4j Browser (grafo da fábrica) | `neo4j` / `senha12345` |
| http://localhost:8081 | Mongo Express (coleções do MongoDB) | — |

No Neo4j Browser, rode `MATCH (n) RETURN n` para ver o grafo inteiro.

### 6. Rodar o pipeline (Bronze → Silver → Gold)

Deixe a ingestão rodar alguns minutos antes, para a Bronze ter dados do dia. Depois:

```powershell
docker compose --profile ingestao stop        # num PC de 8 GB
docker compose --profile pipeline up -d
```

O Airflow leva cerca de 30 segundos para subir. Abra http://localhost:8082 (sem login). A DAG
`pipeline_medalhao` já vem ativada e roda **de hora em hora**. Para rodar agora, clique em
**Trigger**, ou:

```powershell
docker compose exec airflow airflow dags trigger pipeline_medalhao
```

A execução leva menos de 1 minuto e tem 7 tarefas: `aguardar_bronze` → `bronze_para_silver`
(Spark) → `verificar_silver` → `silver_para_gold` (Spark) → `verificar_gold` → `avaliar_alertas`
(Spark), além de `verificar_qualidade`, que roda depois de `verificar_silver`. As contagens de cada
etapa aparecem no log das tarefas.

- `verificar_qualidade` checa a Silver do dia (completude, faixas físicas, integridade com o
  catálogo, coerência do status, quarentena, atualidade) e grava o resultado em `gold/qualidade_dados`.
- `avaliar_alertas` compara os alertas do streaming com as anomalias injetadas pelo simulador e grava
  recall, precisão e atraso por tipo em `gold/avaliacao_alertas`. Se o streaming não rodou no dia,
  termina sem erro.

Para processar outro dia: **Trigger** com a configuração `{"dt": "2026-12-08"}`. Os dias são em UTC.
Rodar de novo não duplica nada: cada job sobrescreve só a partição do dia.

Os dados ficam no RustFS (http://localhost:9001), nos buckets `silver` (`leituras`, `quarentena`)
e `gold` (`metricas_sensor_hora`, `resumo_linha_hora`, `saude_maquina_dia`,
`anomalias_injetadas_hora`, `avaliacao_alertas`, `qualidade_dados`). As tabelas estão descritas em
[docs/modelagem-nosql.md](docs/modelagem-nosql.md#silver-e-gold-entrega-2).

### 7. Abrir o dashboard

```powershell
docker compose --profile pipeline stop        # num PC de 8 GB
docker compose --profile painel up -d
```

Abra http://localhost:8501. O painel lê a Gold e mostra, para o dia escolhido: indicadores
gerais, leituras por status ao longo do dia, disponibilidade de cada sensor por hora, ranking de
saúde das máquinas, anomalias injetadas e métricas detalhadas por sensor.

A página **Alertas** (menu lateral) lê tudo pela API: alertas recentes, histórico do dia por
linha, qualidade da detecção e qualidade dos dados. Ela precisa da API no ar (perfil `ingestao`);
sem a API, mostra um aviso.

| Endereço | O que é | Login |
|---|---|---|
| http://localhost:8082 | Airflow (DAG `pipeline_medalhao`) | — |
| http://localhost:8501 | Dashboard da Gold e página de alertas | — |
| http://localhost:8000/docs | API da plataforma | — |

### 8. Parar tudo

```powershell
$perfis = "--profile", "ingestao", "--profile", "catalogo", "--profile", "pipeline", "--profile", "painel", "--profile", "streaming"
docker compose @perfis stop     # para, mantendo os dados
docker compose @perfis down     # remove os containers, mantém os dados
docker compose @perfis down -v  # apaga TUDO, inclusive os dados
```

### 9. Rodar os testes

```powershell
docker compose run --rm --no-deps ferramentas pytest -q                                   # sem os testes do Spark
docker compose --profile pipeline run --rm --no-deps airflow bash -c "cd /opt/app && pytest -q"  # todos, inclusive Spark
```

Os testes cobrem as regras de detecção (com o simulador como gabarito), o job de streaming com
estado (fonte de arquivos e `availableNow`), a avaliação dos alertas, as verificações de
qualidade, a API (com bancos falsos) e a página de alertas. O teste **ponta a ponta** força
anomalias no simulador e espera os alertas na API. Ele precisa de `ingestao` + `streaming` no ar:

```powershell
docker compose run --rm -e E2E=1 ferramentas pytest -q tests/test_ponta_a_ponta.py
```

## Evidências da Entrega 2

Execução real em 08/12/2026, com o simulador rodando desde as 19h50 (UTC). Durante o teste, o
tópico do Kafka foi reprocessado desde o início (ver [runbook](docs/runbook.md)) e duas mensagens
inválidas foram publicadas de propósito, para exercitar a deduplicação e a quarentena.

**Dashboard** (`app/painel/painel.py`), lendo a Gold:

![Dashboard da camada Gold](docs/evidencias/entrega2/01-painel-dashboard.png)

**DAG no Airflow**: execuções agendadas e manuais, todas com sucesso:

![Execuções da DAG](docs/evidencias/entrega2/02-airflow-dag-execucoes.png)

![Grafo da DAG](docs/evidencias/entrega2/03-airflow-dag-grafo.png)

**Log do job Bronze → Silver**: 65.692 registros lidos da Bronze (com os lotes sobrepostos do
reprocessamento), 27.690 duplicatas removidas, 2 mensagens em quarentena e 37.998 leituras na Silver:

![Log do bronze_para_silver](docs/evidencias/entrega2/04-airflow-log-bronze-para-silver.png)

**Verificação de qualidade da Gold**, sem problemas:

![Log do verificar_gold](docs/evidencias/entrega2/05-airflow-log-verificar-gold.png)

**Buckets no RustFS**: as três camadas do data lake:

![Buckets no RustFS](docs/evidencias/entrega2/06-rustfs-buckets.png)

## Como mandar um erro para análise

Salve a saída do comando num arquivo da pasta `logs`:

```powershell
docker compose --profile ingestao ps 2>&1 | Out-File -Encoding utf8 logs\status.txt
docker compose logs --tail 200 init consumidor simulador 2>&1 | Out-File -Encoding utf8 logs\saida.txt
```

## Configurações que dá para mudar

Copie `.env.example` para `.env` e ajuste. O padrão funciona sem `.env`.

| Variável | Padrão | Efeito |
|---|---|---|
| `SIM_INTERVALO` | `1.0` | segundos entre leituras de cada sensor |
| `SIM_PROB_ANOMALIA` | `0.01` | chance de começar uma anomalia, por leitura |
| `SIM_SEED` | `42` | semente do simulador (mesma semente = mesmos dados) |
| `LOTE_MAX_MENSAGENS` | `2000` | tamanho máximo do lote gravado na Bronze |
| `LOTE_MAX_SEGUNDOS` | `60` | tempo máximo de espera para gravar um lote |

Para rodar a DAG com menos frequência, mude `schedule="@hourly"` em `dags/pipeline_medalhao.py`.

## Estrutura

```
plataforma-iot/
├── docker-compose.yml          serviços, perfis e limites de memória
├── app/                        código Python (vira a imagem plataforma-iot-app)
│   ├── catalogo/               fabrica.json e o script que o gera
│   ├── simulador/              gerador de leituras, envio ao Kafka e anomalias forçadas
│   ├── ingestao/               consumidor e regras da camada Bronze
│   ├── infra/                  criação de buckets, tópicos, schema do Cassandra e cargas
│   ├── streaming/              regras de detecção de anomalias (Python puro)
│   ├── spark/                  jobs Spark (lote e streaming), avaliação dos alertas e verificações
│   ├── api/                    API da plataforma (FastAPI)
│   ├── painel/                 dashboard Streamlit da Gold e página de alertas
│   ├── consultas/              consultas de exemplo e verificação da Bronze
│   ├── comum/                  configuração, logs em JSON, schema das mensagens, leitura do lake
│   └── tests/                  testes automatizados (pytest)
├── dags/                       DAG do Airflow (pipeline_medalhao)
├── pipeline/                   imagem do Airflow com Java e PySpark
├── docs/
│   ├── arquitetura.md
│   ├── modelagem-nosql.md
│   ├── runbook.md              operação e solução de problemas
│   ├── adr/                    registros de decisão de arquitetura (0001 a 0009)
│   └── evidencias/             prints das entregas
└── logs/                       saídas de comandos para análise (fora do Git)
```
