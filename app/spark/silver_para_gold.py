"""Job Spark Silver -> Gold.

Lê um dia de silver/leituras e grava quatro tabelas agregadas em Parquet, particionadas por dt:

  gold/metricas_sensor_hora      estatísticas por sensor e hora (mín, média, máx, desvio,
                                 contagem por status e disponibilidade)
  gold/resumo_linha_hora         volume e percentual por status, por linha e hora
  gold/saude_maquina_dia         percentual de leituras fora do normal por máquina, com ranking
  gold/anomalias_injetadas_hora  anomalias injetadas pelo simulador (gabarito da Entrega 3)

Disponibilidade = leituras do sensor / rodadas do simulador na hora. Como todos os
sensores de uma rodada recebem o mesmo ts, o número de rodadas é o número de ts
distintos na hora. Um sensor "ausente" fica abaixo de 1.

Uso (dentro do container do Airflow):
    spark-submit /opt/app/spark/silver_para_gold.py --dt 2026-12-08
"""
from __future__ import annotations

import argparse
import sys

from comum import config
from comum.log import get_logger
from spark.bronze_para_silver import TABELA_LEITURAS
from spark.sessao import caminho, criar_sessao

log = get_logger("silver_para_gold")


def _conta(condicao):
    from pyspark.sql import functions as F

    return F.sum(F.when(condicao, 1).otherwise(0))


def metricas_sensor_hora(silver):
    from pyspark.sql import functions as F

    rodadas = silver.groupBy("dt", "hora").agg(F.countDistinct("ts").alias("rodadas"))
    metricas = silver.groupBy("dt", "hora", "linha_id", "maquina_id", "sensor_id", "tipo", "unidade").agg(
        F.count("*").alias("leituras"),
        F.round(F.min("valor"), 3).alias("valor_min"),
        F.round(F.avg("valor"), 3).alias("valor_medio"),
        F.round(F.max("valor"), 3).alias("valor_max"),
        F.round(F.stddev_samp("valor"), 3).alias("desvio_padrao"),
        _conta(F.col("status") == "warning").alias("n_warning"),
        _conta(F.col("status") == "error").alias("n_error"),
    )
    return (metricas.join(rodadas, ["dt", "hora"])
            .withColumn("disponibilidade", F.round(F.least(F.lit(1.0), F.col("leituras") / F.col("rodadas")), 4))
            .drop("rodadas"))


def resumo_linha_hora(silver):
    from pyspark.sql import functions as F

    resumo = silver.groupBy("dt", "hora", "linha_id").agg(
        F.count("*").alias("leituras"),
        _conta(F.col("status") == "ok").alias("n_ok"),
        _conta(F.col("status") == "warning").alias("n_warning"),
        _conta(F.col("status") == "error").alias("n_error"),
        F.countDistinct("sensor_id").alias("sensores_ativos"),
    )
    for status in ("ok", "warning", "error"):
        resumo = resumo.withColumn(f"pct_{status}", F.round(100 * F.col(f"n_{status}") / F.col("leituras"), 3))
    return resumo


def saude_maquina_dia(silver):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    gravidade = F.when(F.col("status") == "error", 2).when(F.col("status") == "warning", 1).otherwise(0)
    saude = silver.groupBy("dt", "linha_id", "maquina_id", "tipo_maquina").agg(
        F.count("*").alias("leituras"),
        _conta(F.col("status") != "ok").alias("n_fora_do_normal"),
        F.max(gravidade).alias("_pior"),
    )
    pior = F.when(F.col("_pior") == 2, "error").when(F.col("_pior") == 1, "warning").otherwise("ok")
    ranking = Window.partitionBy("dt").orderBy(F.col("pct_fora_do_normal").desc(), F.col("maquina_id"))
    return (saude
            .withColumn("pct_fora_do_normal", F.round(100 * F.col("n_fora_do_normal") / F.col("leituras"), 3))
            .withColumn("pior_status", pior).drop("_pior")
            .withColumn("ranking", F.row_number().over(ranking)))


def anomalias_injetadas_hora(silver):
    from pyspark.sql import functions as F

    return (silver.where(F.col("anomalia_injetada").isNotNull())
            .groupBy("dt", "hora", "linha_id", "anomalia_injetada")
            .agg(F.count("*").alias("leituras"), F.countDistinct("sensor_id").alias("sensores")))


def agregar(silver) -> dict:
    """Silver -> {nome da tabela gold: DataFrame}."""
    return {
        "metricas_sensor_hora": metricas_sensor_hora(silver),
        "resumo_linha_hora": resumo_linha_hora(silver),
        "saude_maquina_dia": saude_maquina_dia(silver),
        "anomalias_injetadas_hora": anomalias_injetadas_hora(silver),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Silver -> Gold")
    p.add_argument("--dt", required=True, help="dia a processar, AAAA-MM-DD (UTC)")
    args = p.parse_args(argv)
    from pyspark.sql import functions as F

    spark = criar_sessao("silver_para_gold")
    silver = (spark.read.parquet(caminho(config.BUCKET_SILVER, TABELA_LEITURAS))
              .where(F.col("dt") == args.dt).cache())
    if silver.limit(1).count() == 0:
        log.error("silver vazia para o dia", extra={"dados": {"dt": args.dt}})
        spark.stop()
        return 1

    contagens = {}
    for nome, df in agregar(silver).items():
        df.coalesce(1).write.mode("overwrite").partitionBy("dt").parquet(caminho(config.BUCKET_GOLD, nome))
        contagens[nome] = df.count()
    log.info("gold gravada", extra={"dados": {"dt": args.dt, "linhas_por_tabela": contagens}})
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
