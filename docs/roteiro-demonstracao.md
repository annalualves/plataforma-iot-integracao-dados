# Roteiro de demonstração

Este documento explica como instalar, executar e verificar a Plataforma IoT da disciplina
Integração de Dados II. Seguindo as seções na ordem, é possível ver a plataforma inteira
funcionando: os sensores simulados mandando leituras, os dados sendo gravados nos bancos e no data
lake, as anomalias virando alertas em poucos segundos, a API respondendo, o painel mostrando os
indicadores e o pipeline em lote conferindo se a detecção acertou.

Cada passo traz o comando e o resultado esperado. As imagens foram capturadas numa execução real
em 16/12/2026 e estão em [`docs/evidencias/entrega3/`](evidencias/entrega3/).

## Sumário

1. [Requisitos](#1-requisitos)
2. [Tecnologias e arquitetura](#2-tecnologias-e-arquitetura)
3. [Instalação](#3-instalação)
4. [Como o ambiente está organizado](#4-como-o-ambiente-está-organizado)
5. [Execução passo a passo](#5-execução-passo-a-passo)
6. [Endereços e acessos](#6-endereços-e-acessos)
7. [Problemas comuns](#7-problemas-comuns)
8. [Encerrar o ambiente](#8-encerrar-o-ambiente)

## 1. Requisitos

### Máquina

| Item | Mínimo | Recomendado |
|---|---|---|
| Memória RAM | 8 GB | 16 GB |
| Memória disponível para o Docker | 6 GB | 8 GB |
| Espaço em disco | 15 GB livres | 25 GB livres |
| Sistema operacional | Windows 10/11 com WSL 2, macOS ou Linux | |
| Internet | apenas na primeira instalação, para baixar as imagens | |

### Programas

| Programa | Para quê | Observação |
|---|---|---|
| Docker Desktop 4.x (ou Docker Engine com `docker compose` v2) | roda todos os serviços | No Windows, com o backend WSL 2. Em *Settings → Resources*, reserve pelo menos 6 GB de memória. |
| Git | baixar o repositório | |
| Navegador (Chrome, Edge ou Firefox) | abrir o painel, a API e os consoles | |

Não é preciso instalar Python, Java, Spark nem nenhum banco de dados. Tudo roda dentro dos
containers.

## 2. Tecnologias e arquitetura

![Arquitetura da plataforma](evidencias/entrega3/01-arquitetura.png)

As cores indicam em que entrega cada parte foi construída: azul na Entrega 1 (ingestão), verde na
Entrega 2 (lote) e laranja na Entrega 3 (tempo real e API).

| Tecnologia | Versão | Papel na plataforma |
|---|---|---|
| Python | 3.11 | linguagem de todo o código (simulador, ingestão, jobs, API, painel) |
| Apache Kafka | 3.9 (KRaft) | barramento de mensagens: tópicos `sensores.leituras` e `alertas.anomalias` |
| RustFS | 1.0 (imagem `latest`) | data lake compatível com S3, com os buckets `bronze`, `silver` e `gold` |
| Apache Cassandra | 4.1 | séries temporais das leituras e histórico de alertas |
| Redis | 7 | estado atual dos sensores e alertas recentes |
| MongoDB | 7 | catálogo de máquinas, sensores e peças |
| Neo4j | 5 | topologia da fábrica: quem alimenta quem e que peça está em qual máquina |
| Apache Spark (PySpark) | 3.5 | jobs em lote (Bronze → Silver → Gold) e Structured Streaming dos alertas |
| Apache Airflow | 3.3 | orquestra o pipeline em lote (DAG `pipeline_medalhao`, de hora em hora) |
| FastAPI + Uvicorn | 0.168 | API da plataforma, com documentação em `/docs` |
| Streamlit + Altair | 1.68 | painel com os indicadores da Gold e a página de alertas |
| Docker Compose | v2 | sobe o ambiente, dividido em perfis para caber na memória |
| pytest | 8 | testes automatizados (unidade, Spark, API, painel e ponta a ponta) |

### Como as partes se comunicam

- O **simulador** publica no **Kafka** uma leitura por segundo de cada um dos 50 sensores (10
  máquinas em 2 linhas de produção). De vez em quando ele injeta uma anomalia (pico, travado, deriva
  ou ausente) e marca a leitura com o tipo injetado, o que funciona como gabarito.
- O **consumidor** lê o Kafka em lotes de 60 segundos e grava o dado bruto na camada **Bronze** do
  data lake, as séries no **Cassandra** e o último valor de cada sensor no **Redis**.
- O **Spark Structured Streaming** lê o mesmo tópico em paralelo, em micro-lotes de 5 segundos.
  Ele guarda o histórico recente de cada sensor e, quando uma regra de anomalia dispara, grava o
  alerta no Kafka, no Redis, no Cassandra e na Bronze.
- O **Airflow** roda de hora em hora os jobs **Spark** que limpam os dados (Silver), calculam os
  indicadores (Gold), verificam a qualidade e comparam os alertas com o gabarito do simulador.
- O **MongoDB** e o **Neo4j** guardam o catálogo da fábrica, carregado a partir de
  `fabrica.json`.
- A **API** reúne as consultas a todos esses bancos num só lugar, e o **painel** mostra os
  indicadores e os alertas consumindo a API e a Gold.

## 3. Instalação

Os comandos deste documento funcionam no PowerShell (Windows) e no terminal (macOS e Linux),
sempre executados dentro da pasta do projeto. Quando um comando muda entre os sistemas, as duas
formas aparecem.

### 3.1 Baixar o projeto

```powershell
git clone https://github.com/annalualves/plataforma-iot-integracao-dados.git
cd plataforma-iot-integracao-dados
```

### 3.2 Construir as imagens

```powershell
docker compose --profile ingestao --profile pipeline build simulador airflow
```

Na primeira vez leva de 5 a 15 minutos, conforme a internet. São construídas duas imagens:

| Imagem | Tamanho | Usada por |
|---|---|---|
| `plataforma-iot-app` | ~1 GB | simulador, consumidor, API, painel, cargas e ferramentas |
| `plataforma-iot-pipeline` | ~4,8 GB | Airflow e Spark (lote e streaming), com Java e PySpark |

### 3.3 Configuração (opcional)

O projeto funciona sem nenhuma configuração. Para mudar senhas locais ou o ritmo do simulador,
copie `.env.example` para `.env` e altere os valores.

## 4. Como o ambiente está organizado

O ambiente completo não cabe em 8 GB de RAM, por isso os serviços estão divididos em **perfis** do
Docker Compose. Cada perfil sobe um grupo de serviços:

| Perfil | Serviços | Memória aproximada |
|---|---|---|
| `ingestao` | RustFS, Kafka, Cassandra, Redis, console do Kafka, simulador, consumidor e API | ~2,5 GB |
| `streaming` | job Spark de detecção de anomalias (sobe junto com `ingestao`) | +1,1 GB |
| `pipeline` | RustFS, Airflow com Spark local e o PostgreSQL do Airflow | ~1,5 GB parado, ~2,2 GB rodando |
| `painel` | RustFS e o painel Streamlit | ~0,4 GB |
| `catalogo` | MongoDB, Neo4j, Mongo Express, carga do catálogo e API | ~1,5 GB |
| `ferramentas` | container para rodar comandos avulsos (scripts e testes) | só enquanto roda |

Com 8 GB de RAM, mantenha `ingestao`, `streaming` e `painel` ligados e ligue o `pipeline` ou o
`catalogo` apenas quando for usá-los, desligando em seguida. Com 16 GB é possível deixar tudo
ligado.

## 5. Execução passo a passo

### 5.1 Subir a ingestão, o streaming e o painel

```powershell
docker compose --profile ingestao --profile streaming --profile painel up -d
```

O Cassandra demora de 1 a 3 minutos para ficar pronto. Para acompanhar:

```powershell
docker compose --profile ingestao --profile streaming ps
```

**Resultado esperado:** o serviço `init` aparece como **Exited (0)** (ele cria tópicos, tabelas e
buckets e termina) e todos os outros aparecem como **Up**.

![Serviços no ar](evidencias/entrega3/03-servicos-no-ar.png)

### 5.2 Conferir os dados chegando

No **console do Kafka** (http://localhost:8080), abra o tópico `sensores.leituras`: as mensagens
aparecem em tempo real, uma por sensor por segundo. O tópico `alertas.anomalias` recebe os alertas
gerados pelo streaming.

![Tópico de alertas no Kafka](evidencias/entrega3/11-kafka-topico-alertas.png)

No **console do RustFS** (http://localhost:9001, usuário `rustfsadmin`, senha `rustfsadmin123`)
estão os três buckets do data lake. Depois de 1 ou 2 minutos, o bucket `bronze` tem a pasta
`sensores/`, com as leituras brutas, e a pasta `alertas/`, com os alertas do streaming.

![Buckets no RustFS](evidencias/entrega3/12-rustfs-buckets.png)

### 5.3 Acompanhar a detecção de anomalias

```powershell
docker compose logs -f --tail 5 streaming
```

A cada micro-lote que gera alertas aparece uma linha com a quantidade de cada tipo. Para sair do
log use **Ctrl+C**; o serviço continua rodando.

![Log do streaming](evidencias/entrega3/05-logs-streaming.png)

O job aplica quatro regras, sempre olhando o histórico recente de cada sensor:

![Fluxo do streaming](evidencias/entrega3/02-streaming-alertas.png)

| Anomalia | Regra |
|---|---|
| pico | valor acima do limite de erro do sensor e pelo menos 4 desvios acima da média das 5 leituras anteriores |
| travado | 8 leituras iguais seguidas |
| deriva | 10 leituras subindo, com alta de pelo menos 1 desvio e passos regulares |
| ausente | mais de 8 segundos sem leitura, medidos pelo tempo das próprias leituras |

Um alerta que já está aberto para um sensor não é repetido, e o estado de cada sensor fica salvo
num checkpoint, de modo que o job pode ser reiniciado sem perder o histórico.

### 5.4 Forçar anomalias e medir o tempo de detecção

O simulador injeta anomalias sozinho, mas também é possível pedir uma de cada tipo e cronometrar
quanto tempo cada uma leva para aparecer na API:

```powershell
docker compose run --rm ferramentas python -m simulador.forcar_anomalia --tipo todos --esperar
```

O comando escolhe uma máquina sem alertas recentes, pede as quatro anomalias e consulta a API até
cada alerta aparecer.

![Anomalias forçadas e detectadas](evidencias/entrega3/04-forcar-anomalias.png)

**Resultado esperado:** os quatro tipos detectados, cada um no tempo típico da tabela abaixo.

| Anomalia | Tempo típico | Por quê |
|---|---|---|
| pico | ~5 s | basta uma leitura; o tempo é o do micro-lote de 5 s |
| travado | ~10 s | precisa de 8 leituras iguais |
| deriva | 10 a 15 s | precisa de 10 leituras subindo |
| ausente | 15 a 20 s | 8 s sem leitura, mais 5 s de tolerância para leituras atrasadas |

Para forçar um só tipo num sensor específico:

```powershell
docker compose run --rm ferramentas python -m simulador.forcar_anomalia --tipo pico --sensor S-L1-M01-TEMP --esperar
```

### 5.5 Consultar a API

A documentação interativa fica em http://localhost:8000/docs. Cada endpoint pode ser testado em
**Try it out → Execute**.

![Documentação da API](evidencias/entrega3/07-api-docs.png)

| Endpoint | O que responde | Banco consultado |
|---|---|---|
| `GET /saude` | situação de cada banco | todos |
| `GET /sensores/parados` | sensores sem enviar há mais de N segundos | Redis |
| `GET /sensores/{sensor_id}/ultimo` | último valor conhecido do sensor | Redis |
| `GET /sensores/{sensor_id}/leituras` | leituras do sensor num dia | Cassandra |
| `GET /alertas/recentes` | alertas dos últimos N minutos | Redis |
| `GET /alertas` | histórico de alertas de uma linha num dia | Cassandra |
| `GET /maquinas/{maquina_id}` | máquina com seus sensores e peças | MongoDB |
| `GET /maquinas/{maquina_id}/impacto` | máquinas afetadas em sequência se esta parar | Neo4j |
| `GET /pecas/{peca_id}/impacto` | máquinas que usam a peça e as afetadas em seguida | Neo4j |
| `GET /gold/{tabela}` | linhas de uma tabela da camada Gold num dia | RustFS |

Consultas para conferir o funcionamento:

1. `GET /alertas/recentes` com `minutos = 2`: mostra os alertas forçados no passo 5.4.
2. `GET /alertas` com `linha = L2`: histórico de alertas do dia, vindo do Cassandra.
3. `GET /sensores/S-L1-M01-TEMP/ultimo`: último valor do sensor, vindo do Redis.
4. `GET /sensores/S-XXX/ultimo`: responde **404**, porque o sensor não existe no catálogo.
5. `GET /saude`: com o perfil `catalogo` desligado, MongoDB e Neo4j aparecem como
   `indisponivel` e a situação geral como `parcial`. Os endpoints desses bancos respondem **503**
   indicando qual perfil subir, em vez de dar erro.

Pelo terminal, a mesma consulta (no Windows, use `curl.exe` no lugar de `curl`):

```powershell
curl "http://localhost:8000/alertas/recentes?minutos=2"
```

![Resposta de /alertas/recentes](evidencias/entrega3/06-api-alertas-recentes.png)

### 5.6 Rodar o pipeline em lote

Deixe a ingestão rodando por pelo menos 15 minutos antes deste passo, para que haja dados
suficientes. Depois suba o Airflow e dispare a DAG:

```powershell
docker compose --profile pipeline up -d
docker compose exec airflow airflow dags trigger pipeline_medalhao
```

Em http://localhost:8082 abra a DAG `pipeline_medalhao` e aguarde as 7 tarefas ficarem verdes, o
que leva de 1 a 3 minutos:

| Tarefa | O que faz |
|---|---|
| `aguardar_bronze` | espera haver dados na Bronze |
| `bronze_para_silver` | limpa, tipa e valida as leituras; o que não passa vai para quarentena |
| `verificar_silver` | confere se a Silver foi gerada corretamente |
| `silver_para_gold` | calcula os indicadores por máquina, linha e hora |
| `verificar_gold` | confere se a Gold foi gerada corretamente |
| `verificar_qualidade` | sete checagens de qualidade da Silver (completude, unicidade, faixa física e outras) |
| `avaliar_alertas` | compara os alertas do streaming com o gabarito do simulador |

![DAG no Airflow](evidencias/entrega3/10-airflow-dag.png)

Com 8 GB de RAM, desligue o Airflow ao final para liberar memória:

```powershell
docker compose --profile pipeline stop
```

### 5.7 Abrir o painel

Em http://localhost:8501 há duas páginas no menu lateral.

A página **painel** mostra os indicadores da camada Gold: leituras por status, disponibilidade de
cada sensor por hora e o ranking de saúde das máquinas.

![Painel da Gold](evidencias/entrega3/09-painel-gold.png)

A página **Alertas** lê os dados pela API: quantidade de alertas por tipo nos últimos minutos, a
tabela dos alertas recentes, o histórico do dia por máquina e, no final, a qualidade da detecção e
dos dados calculadas pela DAG.

![Página de alertas](evidencias/entrega3/08-painel-alertas.png)

### 5.8 Ver a qualidade da detecção

A tarefa `avaliar_alertas` mede quantas anomalias injetadas viraram alerta (recall), quantos
alertas eram anomalias de verdade (precisão) e quanto tempo a detecção levou. O resultado aparece
no fim da página Alertas e também em `GET /gold/avaliacao_alertas` na API.

Resultado da execução de 16/12/2026, com cerca de 1h30 de dados (21:03 a 22:29 UTC):

| Anomalia | Episódios | Detectados | Recall | Precisão | Atraso mediano |
|---|---|---|---|---|---|
| pico | 592 | 578 | 97,6% | 100% | 4,3 s |
| travado | 558 | 541 | 97,0% | 99,6% | 4,3 s |
| deriva | 577 | 550 | 95,3% | 98,9% | 4,4 s |
| ausente | 563 | 556 | 98,8% | 100% | 21,3 s |

A meta do projeto era 80% de recall e de precisão. Na mesma execução, as sete checagens de
qualidade da Silver passaram: completude de 95,7% (264 mil leituras; a diferença são os sensores
que o simulador deixa sem enviar de propósito) e nenhuma leitura duplicada, fora da faixa física,
sem cadastro no catálogo ou em quarentena.

### 5.9 Carregar o catálogo (MongoDB e Neo4j)

Com 8 GB de RAM, pare o `pipeline` antes deste passo. Depois:

```powershell
docker compose --profile catalogo up -d
```

O serviço `carga-catalogo` carrega o MongoDB e o Neo4j a partir de `fabrica.json` e termina
sozinho em cerca de 1 minuto. A partir daí, os endpoints de catálogo da API passam a responder:

- `GET /maquinas/L1-M04`: a máquina com seus sensores e peças.
- `GET /maquinas/L1-M04/impacto`: as máquinas que param em sequência se ela parar.
- `GET /pecas/P-001/impacto`: as máquinas que usam a peça e as afetadas em seguida.

Os dados também podem ser vistos no Mongo Express (http://localhost:8081) e no Neo4j Browser
(http://localhost:7474, usuário `neo4j`, senha `senha12345`).

### 5.10 Rodar os testes

A suíte completa leva cerca de 1 minuto:

```powershell
docker compose --profile pipeline run --rm --no-deps airflow bash -c "cd /opt/app && pytest -q"
```

**Resultado esperado:** 68 testes passando e 3 ignorados. Dois são o teste ponta a ponta, que só
roda com a plataforma no ar (veja abaixo), e o outro é o teste do painel, que roda na imagem
`plataforma-iot-app`, onde o Streamlit está instalado.

![Testes](evidencias/entrega3/13-testes.png)

O teste ponta a ponta força anomalias no simulador e espera os alertas chegarem na API. Ele precisa
dos perfis `ingestao` e `streaming` no ar:

```powershell
docker compose run --rm -e E2E=1 ferramentas pytest -q tests/test_ponta_a_ponta.py
```

## 6. Endereços e acessos

| Serviço | Endereço | Login |
|---|---|---|
| Painel (Gold e Alertas) | http://localhost:8501 | não tem |
| API (documentação interativa) | http://localhost:8000/docs | não tem |
| Console do Kafka | http://localhost:8080 | não tem |
| Console do RustFS | http://localhost:9001 | `rustfsadmin` / `rustfsadmin123` |
| Airflow | http://localhost:8082 | não tem |
| Mongo Express | http://localhost:8081 | não tem |
| Neo4j Browser | http://localhost:7474 | `neo4j` / `senha12345` |

## 7. Problemas comuns

| Sintoma | Solução |
|---|---|
| `init` reinicia várias vezes | O Cassandra ainda está subindo. Aguarde 2 minutos. |
| Algum container aparece como **Exited (137)** | Faltou memória. Pare o `pipeline` ou o `catalogo` e suba de novo o serviço que caiu. |
| `forcar_anomalia` responde "NÃO detectado no prazo" | O sensor escolhido já estava numa anomalia natural. Rode o comando de novo; ele escolhe outra máquina. |
| A página Alertas mostra "API fora do ar" | Suba a ingestão: `docker compose --profile ingestao up -d`. |
| `/gold/avaliacao_alertas` responde 404 | A DAG ainda não rodou no dia. Veja o passo 5.6. |
| O streaming não gera alertas | Veja `docker compose logs --tail 50 streaming`. Se houver erro de checkpoint, rode `docker compose --profile streaming down` e `docker volume rm plataforma-iot_streaming-checkpoints`, e suba o perfil de novo. |
| Porta ocupada (`port is already allocated`) | Feche o programa que usa a porta ou troque o número à esquerda em `ports:` no `docker-compose.yml`. |

Mais casos em [runbook.md](runbook.md).

## 8. Encerrar o ambiente

No PowerShell (Windows):

```powershell
$perfis = "--profile", "ingestao", "--profile", "catalogo", "--profile", "pipeline", "--profile", "painel", "--profile", "streaming"
docker compose @perfis stop      # para tudo e mantém os dados
docker compose @perfis down -v   # remove tudo, inclusive os dados
```

No terminal (macOS e Linux):

```bash
perfis="--profile ingestao --profile catalogo --profile pipeline --profile painel --profile streaming"
docker compose $perfis stop      # para tudo e mantém os dados
docker compose $perfis down -v   # remove tudo, inclusive os dados
```
