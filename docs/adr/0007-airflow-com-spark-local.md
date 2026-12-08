# ADR 0007 — Airflow standalone com Spark em modo local no mesmo container

- **Status:** aceita
- **Data:** 2026-12-08

## Contexto

A Entrega 2 pede jobs Spark orquestrados por DAGs do Airflow. O ambiente precisa continuar
cabendo nos ~4 GB que o Docker Desktop usa num notebook de 8 GB (ADR 0005). Uma instalação
"de produção" (Airflow com webserver, scheduler e workers separados, mais um cluster Spark com
master e workers) passaria fácil de 6 GB.

## Decisão

- **Uma imagem** (`pipeline/Dockerfile`), baseada na oficial `apache/airflow:3.3.2-python3.11`,
  com Java 17, PySpark 3.5 e os conectores `hadoop-aws` baixados no build.
- **`airflow standalone`** num só container (api-server, scheduler, dag-processor e triggerer),
  com `LocalExecutor` e metadados num PostgreSQL pequeno (`airflow-db`).
- **Spark em modo local** (`local[2]`, driver com 768 MB), chamado por `spark-submit` num
  `BashOperator`. O código dos jobs fica em `app/spark/` e reaproveita `app/comum/` (configuração,
  schema, catálogo, logs).
- **Verificações de qualidade** em Python puro com pyarrow (`spark/verificacoes.py`), sem subir
  outra JVM.
- **Perfis:** `pipeline` (RustFS + Airflow + Postgres, ~3 GB) e `painel` (RustFS + Streamlit),
  separados da `ingestao`.
- A DAG fica versionada em `dags/` e é montada no container. Os jobs também são montados
  (`./app:/opt/app`), então uma mudança de código não exige rebuild.
- Login desligado (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`): o ambiente é só local.

## Consequências

- O pipeline inteiro sobe com um comando e cabe no limite de memória.
- O mesmo código roda manualmente (`docker compose exec airflow spark-submit ...`) e pela DAG.
- O Spark local não escala horizontalmente. Para 50 sensores (~180 mil leituras por dia), um
  dia é processado em poucos segundos. Para crescer, troca-se `--master local[2]` por um cluster,
  sem mudar os jobs.
- Airflow e Spark disputam a memória do mesmo container: `max_active_runs=1` e
  `AIRFLOW__CORE__PARALLELISM=2` evitam dois jobs Spark ao mesmo tempo.
- Para gerar a Bronze e depois processá-la numa máquina de 8 GB, os perfis são usados em
  sequência (`ingestao` → `pipeline` → `painel`).

## Alternativas consideradas

- **Cluster Spark standalone (master + worker) com `SparkSubmitOperator`:** mais próximo de
  produção, mas com +1,5 GB de memória e mais configuração de rede.
- **`DockerOperator`:** exigiria montar o socket do Docker no container do Airflow, o que é
  frágil no Docker Desktop do Windows e um risco de segurança.
- **Airflow 2.10:** fim de suporte em 2026. O Airflow 3 é a versão atual.
