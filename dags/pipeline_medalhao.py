"""DAG do pipeline medalhão: Bronze -> Silver -> Gold.

Roda de hora em hora e reprocessa o dia inteiro (UTC). Como os jobs
sobrescrevem só a partição dt do dia, rodar de novo não duplica nada.

Para reprocessar outro dia: Trigger DAG w/ config -> {"dt": "2026-12-08"}.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param

# Dia a processar: o parâmetro dt, se informado; senão o dia de "agora menos 10 minutos" (UTC),
# para a execução da meia-noite ainda fechar o dia anterior. No Airflow 3 uma execução manual
# pode não ter logical_date, por isso o run_after como alternativa.
DT = ("{{ params.dt or ((dag_run.logical_date or dag_run.run_after) - macros.timedelta(minutes=10))"
      ".strftime('%Y-%m-%d') }}")
SPARK_SUBMIT = "cd /opt/app && spark-submit --master 'local[2]' --driver-memory 768m"

DOC = """
### Pipeline medalhão da plataforma IoT

| Tarefa | O que faz |
|---|---|
| `aguardar_bronze` | confere se há arquivos da Bronze para o dia |
| `bronze_para_silver` | Spark: valida, deduplica e grava Parquet em `silver/leituras` (inválidas em `silver/quarentena`) |
| `verificar_silver` | qualidade: partição não vazia, sem duplicatas, sem nulos |
| `silver_para_gold` | Spark: agregados em `gold/*` |
| `verificar_gold` | qualidade: tabelas não vazias, disponibilidade entre 0 e 1 |
| `verificar_qualidade` | relatório de qualidade da Silver (completude, faixas, integridade...) em `gold/qualidade_dados` |
| `avaliar_alertas` | Spark: alertas do streaming x gabarito do simulador, em `gold/avaliacao_alertas` |

Parâmetro `dt` (AAAA-MM-DD, UTC): dia a processar. Vazio = dia corrente (UTC) da execução.
"""


def aguardar_bronze(dt: str) -> int:
    """Falha (e o Airflow tenta de novo) se a Bronze ainda não tem arquivos para o dia."""
    from comum import config
    from ingestao.bronze import PREFIXO
    from ingestao.consumidor_bronze import criar_s3

    resposta = criar_s3().list_objects_v2(Bucket=config.BUCKET_BRONZE, Prefix=f"{PREFIXO}/dt={dt}/", MaxKeys=1000)
    arquivos = resposta.get("KeyCount", 0)
    if not arquivos:
        raise RuntimeError(f"Bronze sem arquivos para dt={dt}. O perfil 'ingestao' rodou nesse dia?")
    print(f"Bronze dt={dt}: {arquivos}{'+' if resposta.get('IsTruncated') else ''} arquivos")
    return arquivos


with DAG(
    dag_id="pipeline_medalhao",
    description="Bronze -> Silver -> Gold com Spark, de hora em hora",
    doc_md=DOC,
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    params={"dt": Param(None, type=["null", "string"], description="Dia a processar (AAAA-MM-DD, UTC)")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["iot", "spark", "medalhao"],
) as dag:
    t_aguardar = PythonOperator(task_id="aguardar_bronze", python_callable=aguardar_bronze,
                                op_kwargs={"dt": DT})
    t_silver = BashOperator(task_id="bronze_para_silver",
                            bash_command=f"{SPARK_SUBMIT} spark/bronze_para_silver.py --dt {DT}")
    t_verif_silver = BashOperator(task_id="verificar_silver",
                                  bash_command=f"cd /opt/app && python -m spark.verificacoes --camada silver --dt {DT}")
    t_gold = BashOperator(task_id="silver_para_gold",
                          bash_command=f"{SPARK_SUBMIT} spark/silver_para_gold.py --dt {DT}")
    t_verif_gold = BashOperator(task_id="verificar_gold",
                                bash_command=f"cd /opt/app && python -m spark.verificacoes --camada gold --dt {DT}")

    t_qualidade = BashOperator(task_id="verificar_qualidade",
                               bash_command=f"cd /opt/app && python -m spark.verificacoes --camada qualidade --dt {DT}")
    # sem alertas no dia (perfil streaming desligado), o job registra isso e termina com sucesso
    t_avaliar = BashOperator(task_id="avaliar_alertas",
                             bash_command=f"{SPARK_SUBMIT} spark/avaliar_alertas.py --dt {DT}")

    t_aguardar >> t_silver >> t_verif_silver >> t_gold >> t_verif_gold >> t_avaliar
    t_verif_silver >> t_qualidade
