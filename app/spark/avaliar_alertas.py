"""Job Spark: avalia os alertas do streaming contra o gabarito do simulador.

Entradas (um dia, dt):
  - silver/leituras: cada leitura traz `anomalia_injetada` (pico, travado, deriva);
  - bronze/alertas: os alertas gravados pelo streaming (spark/streaming_alertas.py).

Gabarito em episódios, por sensor:
  - pico, travado, deriva: leituras seguidas com a mesma anomalia_injetada (cada pico é
    um episódio);
  - ausente: o simulador não envia nada, então o episódio é a lacuna entre duas leituras
    do sensor, desde que a fábrica tenha seguido enviando (>= MIN_RODADAS_AUSENTE rodadas
    de outros sensores no meio). Sem esse filtro, parar o simulador viraria "ausente".

Um alerta acerta se for do mesmo sensor e tipo e começar dentro do episódio (com folga de
FOLGA_S segundos). Saída em gold/avaliacao_alertas (dt), uma linha por tipo:
  episodios, detectados, recall, alertas, alertas_corretos, precisao, atraso_mediano_s.

Só entram episódios dentro do período em que o streaming estava rodando (do primeiro ao
último alerta do dia), para não contar como "não detectado" o que aconteceu com ele parado.
E só entram alertas do período que a Silver já cobre: o streaming está à frente do lote,
e um alerta mais novo que a última leitura da Silver ainda não tem gabarito.

Uso:
    spark-submit /opt/app/spark/avaliar_alertas.py --dt 2026-12-16
"""
from __future__ import annotations

import argparse
import sys

from comum import config
from comum.log import get_logger
from spark.bronze_para_silver import TABELA_LEITURAS
from spark.sessao import caminho, criar_sessao

log = get_logger("avaliar_alertas")

FOLGA_S = 2
LACUNA_MIN_S = 5
MIN_RODADAS_AUSENTE = 5
TIPOS = ("pico", "travado", "deriva", "ausente")
ESQUEMA_ALERTA = ("sensor_id string, maquina_id string, linha_id string, tipo string, anomalia string, "
                  "ts_inicio string, valor double, detalhe string, detectado_em string")


def episodios_injetados(silver):
    """Episódios de pico, travado e deriva: (sensor_id, anomalia, inicio, fim)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    por_sensor = Window.partitionBy("sensor_id").orderBy("ts")
    marcado = (silver.select("sensor_id", "ts", "anomalia_injetada")
               .withColumn("anterior", F.lag("anomalia_injetada").over(por_sensor))
               .withColumn("novo", F.when(
                   F.col("anomalia_injetada").isNotNull()
                   & ((F.col("anomalia_injetada") == "pico")
                      | F.col("anterior").isNull()
                      | (F.col("anterior") != F.col("anomalia_injetada"))), 1).otherwise(0))
               .withColumn("episodio", F.sum("novo").over(por_sensor.rowsBetween(Window.unboundedPreceding, 0))))
    return (marcado.where(F.col("anomalia_injetada").isNotNull())
            .groupBy("sensor_id", "episodio", F.col("anomalia_injetada").alias("anomalia"))
            .agg(F.min("ts").alias("inicio"), F.max("ts").alias("fim"))
            .drop("episodio"))


def episodios_ausente(silver):
    """Lacunas de um sensor enquanto a fábrica seguia enviando: (sensor_id, 'ausente', inicio, fim)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    por_sensor = Window.partitionBy("sensor_id").orderBy("ts")
    lacunas = (silver.select("sensor_id", "ts")
               .withColumn("proxima", F.lead("ts").over(por_sensor))
               .where(F.col("proxima").cast("double") - F.col("ts").cast("double") > LACUNA_MIN_S)
               .select("sensor_id", F.col("ts").alias("inicio"), F.col("proxima").alias("fim")))
    rodadas = silver.select("ts").distinct()
    contagem = (F.broadcast(lacunas.select("inicio", "fim").distinct()).alias("l")
                .join(rodadas.alias("r"), (F.col("r.ts") > F.col("l.inicio")) & (F.col("r.ts") < F.col("l.fim")))
                .groupBy("l.inicio", "l.fim").agg(F.count("*").alias("rodadas")))
    return (lacunas.join(contagem, ["inicio", "fim"])
            .where(F.col("rodadas") >= MIN_RODADAS_AUSENTE)
            .select("sensor_id", F.lit("ausente").alias("anomalia"), "inicio", "fim"))


def recortar_alertas(alertas, silver):
    """Mantém só os alertas que começam no período coberto pela Silver."""
    from pyspark.sql import functions as F

    limites = silver.agg(F.min("ts").alias("de"), F.max("ts").alias("ate"))
    inicio = F.col("ts_inicio").cast("timestamp")
    return (alertas.crossJoin(F.broadcast(limites))
            .where((inicio >= F.col("de")) & (inicio <= F.col("ate")))
            .drop("de", "ate"))


def avaliar(episodios, alertas, dt: str):
    """Cruza episódios e alertas e calcula as métricas por tipo de anomalia."""
    from pyspark.sql import functions as F

    alertas = (alertas.select("sensor_id", "anomalia",
                              F.col("ts_inicio").cast("timestamp").alias("ts_alerta"),
                              F.col("detectado_em").cast("timestamp").alias("detectado_em"))
               .dropDuplicates(["sensor_id", "anomalia", "ts_alerta"]))
    janela = alertas.agg(F.min("ts_alerta").alias("de"), F.max("ts_alerta").alias("ate"))
    episodios = (episodios.crossJoin(janela)
                 .where((F.col("inicio") >= F.col("de")) & (F.col("inicio") <= F.col("ate")))
                 .drop("de", "ate")
                 .withColumn("episodio_id", F.monotonically_increasing_id()))

    folga = F.expr(f"INTERVAL {FOLGA_S} SECONDS")
    casados = (alertas.alias("a").join(
        episodios.alias("e"),
        (F.col("a.sensor_id") == F.col("e.sensor_id")) & (F.col("a.anomalia") == F.col("e.anomalia"))
        & (F.col("a.ts_alerta") >= F.col("e.inicio") - folga) & (F.col("a.ts_alerta") <= F.col("e.fim") + folga),
        "left")
        .select("a.sensor_id", "a.anomalia", "a.ts_alerta", "a.detectado_em", "e.episodio_id"))

    por_alerta = (casados.groupBy("anomalia").agg(
        F.countDistinct("sensor_id", "ts_alerta").alias("alertas"),
        F.countDistinct(F.when(F.col("episodio_id").isNotNull(), F.struct("sensor_id", "ts_alerta")))
         .alias("alertas_corretos"),
        # mediana: depois de uma reinicialização o streaming reprocessa o atraso acumulado, o que
        # distorceria a média
        F.round(F.percentile_approx(F.col("detectado_em").cast("double") - F.col("ts_alerta").cast("double"), 0.5), 2)
         .alias("atraso_mediano_s")))
    por_episodio = (episodios.groupBy("anomalia").agg(F.count("*").alias("episodios"))
                    .join(casados.where("episodio_id is not null").groupBy("anomalia")
                          .agg(F.countDistinct("episodio_id").alias("detectados")), "anomalia", "left"))

    tipos = episodios.sparkSession.createDataFrame([(t,) for t in TIPOS], "anomalia string")
    return (tipos.join(por_episodio, "anomalia", "left").join(por_alerta, "anomalia", "left")
            .fillna(0, ["episodios", "detectados", "alertas", "alertas_corretos"])
            .withColumn("recall", F.when(F.col("episodios") > 0,
                                         F.round(F.col("detectados") / F.col("episodios"), 4)))
            .withColumn("precisao", F.when(F.col("alertas") > 0,
                                           F.round(F.col("alertas_corretos") / F.col("alertas"), 4)))
            .crossJoin(janela.select(F.col("de").alias("periodo_inicio"), F.col("ate").alias("periodo_fim")))
            .withColumn("dt", F.lit(dt))
            .select("dt", "anomalia", "episodios", "detectados", "recall", "alertas", "alertas_corretos",
                    "precisao", "atraso_mediano_s", "periodo_inicio", "periodo_fim"))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Avalia os alertas contra o gabarito do simulador")
    p.add_argument("--dt", required=True)
    args = p.parse_args(argv)
    from pyspark.sql import functions as F
    from pyspark.sql.utils import AnalysisException

    spark = criar_sessao("avaliar_alertas")
    try:
        alertas = spark.read.schema(ESQUEMA_ALERTA).json(caminho(config.BUCKET_BRONZE, "alertas", f"dt={args.dt}"))
        n_alertas = alertas.count()
    except AnalysisException:
        n_alertas = 0
    if n_alertas == 0:
        log.info("sem alertas no dia; o perfil streaming rodou?", extra={"dados": {"dt": args.dt}})
        spark.stop()
        return 0

    silver = (spark.read.parquet(caminho(config.BUCKET_SILVER, TABELA_LEITURAS))
              .where(F.col("dt") == args.dt).cache())
    episodios = episodios_injetados(silver).unionByName(episodios_ausente(silver))
    resultado = avaliar(episodios, recortar_alertas(alertas, silver), args.dt).cache()
    resultado.coalesce(1).write.mode("overwrite").partitionBy("dt").parquet(
        caminho(config.BUCKET_GOLD, "avaliacao_alertas"))
    log.info("avaliacao gravada", extra={"dados": {"dt": args.dt, "alertas_lidos": n_alertas, "por_tipo": [
        {k: (str(v) if k.startswith("periodo") else v) for k, v in r.asDict().items() if k != "dt"}
        for r in resultado.collect()]}})
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
