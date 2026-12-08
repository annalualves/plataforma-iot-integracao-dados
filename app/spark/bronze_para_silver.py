"""Job Spark Bronze -> Silver.

Lê um dia da Bronze (JSONL bruto) e grava na Silver, em Parquet:
  - silver/leituras/dt=AAAA-MM-DD     leituras válidas, deduplicadas, tipadas e enriquecidas
  - silver/quarentena/dt=AAAA-MM-DD   o que não passou na validação, com o motivo

Regras:
  1. Validação: a mesma do consumidor (comum/esquema.py): campos obrigatórios,
     status em {ok, warning, error} e ts em ISO 8601.
  2. Deduplicação: primeiro por (partição, offset) do Kafka, que remove lotes
     regravados na Bronze; depois por (sensor_id, ts), a chave natural da leitura
     (a mesma chave primária do Cassandra).
  3. Enriquecimento com o catálogo (tipo e posição da máquina).

Uso (dentro do container do Airflow):
    spark-submit /opt/app/spark/bronze_para_silver.py --dt 2026-12-08
"""
from __future__ import annotations

import argparse
import sys

from comum import config
from comum.catalogo import carregar_catalogo
from comum.esquema import CAMPOS_OBRIGATORIOS
from comum.log import get_logger
from ingestao.bronze import PREFIXO
from spark.esquemas import esquema_bronze
from spark.sessao import caminho, criar_sessao

log = get_logger("bronze_para_silver")

STATUS_VALIDOS = ["ok", "warning", "error"]
TABELA_LEITURAS = "leituras"
TABELA_QUARENTENA = "quarentena"


def com_motivo(df):
    """Acrescenta a coluna `motivo`: nula se a leitura é válida, senão o primeiro problema encontrado."""
    from pyspark.sql import functions as F

    regras = [(F.col("dado").isNull(),
               F.concat(F.lit("json invalido: "), F.coalesce(F.col("_erro_parse"), F.lit("sem dado"))))]
    regras += [(F.col(f"dado.{campo}").isNull(), F.lit(f"campo ausente ou com tipo invalido: {campo}"))
               for campo in CAMPOS_OBRIGATORIOS]
    regras += [
        (~F.col("dado.status").isin(STATUS_VALIDOS), F.lit("status invalido")),
        (F.col("dado.ts").cast("timestamp").isNull(), F.lit("ts nao e ISO 8601")),
    ]
    motivo = F.lit(None).cast("string")
    for condicao, texto in reversed(regras):  # a primeira regra que falhar define o motivo
        motivo = F.when(condicao, texto).otherwise(motivo)
    return df.withColumn("motivo", motivo)


def separar_validas(bronze):
    """Divide a Bronze em (validas, quarentena)."""
    from pyspark.sql import functions as F

    marcado = com_motivo(bronze)
    validas = marcado.where(F.col("motivo").isNull()).drop("motivo")
    quarentena = marcado.where(F.col("motivo").isNotNull()).select(
        F.col("motivo"),
        F.coalesce(F.col("bruto"), F.to_json(F.col("dado"))).alias("conteudo"),
        F.col("_kafka.particao").alias("kafka_particao"),
        F.col("_kafka.offset").alias("kafka_offset"),
        F.col("_ingestao_ts").alias("ingestao_ts"),
    ).dropDuplicates(["kafka_particao", "kafka_offset"])  # lote regravado não duplica a quarentena
    return validas, quarentena


def achatar(validas):
    """Transforma o registro da Bronze em colunas tipadas da Silver."""
    from pyspark.sql import functions as F

    ts = F.col("dado.ts").cast("timestamp")
    return validas.select(
        *[F.col(f"dado.{c}").alias(c) for c in ("evento_id", "sensor_id", "maquina_id", "linha_id",
                                                 "setor", "tipo", "valor", "unidade", "status")],
        ts.alias("ts"),
        F.hour(ts).alias("hora"),
        F.col("dado.anomalia_injetada").alias("anomalia_injetada"),
        F.col("dado.versao_schema").cast("int").alias("versao_schema"),
        F.col("_kafka.particao").alias("kafka_particao"),
        F.col("_kafka.offset").alias("kafka_offset"),
        F.col("_ingestao_ts").cast("timestamp").alias("ingestao_ts"),
    )


def deduplicar(leituras):
    """Remove duplicatas por (partição, offset) e depois por (sensor_id, ts), mantendo a ingestão mais recente."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    def manter_uma(df, chaves):
        janela = Window.partitionBy(*chaves).orderBy(F.col("ingestao_ts").desc_nulls_last())
        return df.withColumn("_n", F.row_number().over(janela)).where("_n = 1").drop("_n")

    return manter_uma(manter_uma(leituras, ["kafka_particao", "kafka_offset"]), ["sensor_id", "ts"])


def enriquecer(spark, leituras, catalogo: dict):
    """Acrescenta o tipo e a posição da máquina, vindos do catálogo (tabela pequena, broadcast)."""
    from pyspark.sql import functions as F

    maquinas = spark.createDataFrame(
        [(m["id"], m["tipo"], m["posicao_na_linha"]) for m in catalogo["maquinas"]],
        "maquina_id string, tipo_maquina string, posicao_na_linha int",
    )
    return leituras.join(F.broadcast(maquinas), "maquina_id", "left")


def transformar(spark, bronze, catalogo: dict, dt: str):
    """Bronze -> (silver_leituras, silver_quarentena), ambas com a coluna de partição dt."""
    from pyspark.sql import functions as F

    validas, quarentena = separar_validas(bronze)
    leituras = enriquecer(spark, deduplicar(achatar(validas)), catalogo)
    return leituras.withColumn("dt", F.lit(dt)), quarentena.withColumn("dt", F.lit(dt))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Bronze -> Silver")
    p.add_argument("--dt", required=True, help="dia a processar, AAAA-MM-DD (UTC)")
    args = p.parse_args(argv)
    from pyspark.sql import functions as F

    spark = criar_sessao("bronze_para_silver")
    origem = caminho(config.BUCKET_BRONZE, PREFIXO, f"dt={args.dt}")
    bronze = spark.read.schema(esquema_bronze()).json(origem).cache()

    validas, quarentena = separar_validas(bronze)
    achatadas = achatar(validas).cache()
    leituras = enriquecer(spark, deduplicar(achatadas), carregar_catalogo()).withColumn("dt", F.lit(args.dt))
    quarentena = quarentena.withColumn("dt", F.lit(args.dt)).cache()
    contagens = {"lidas_da_bronze": bronze.count(), "validas": achatadas.count(),
                 "quarentena": quarentena.count()}

    destino = caminho(config.BUCKET_SILVER, TABELA_LEITURAS)
    leituras.coalesce(2).write.mode("overwrite").partitionBy("dt").parquet(destino)
    if contagens["quarentena"]:
        quarentena.coalesce(1).write.mode("overwrite").partitionBy("dt").parquet(
            caminho(config.BUCKET_SILVER, TABELA_QUARENTENA))

    contagens["leituras_silver"] = spark.read.parquet(destino).where(F.col("dt") == args.dt).count()
    contagens["duplicatas_removidas"] = contagens["validas"] - contagens["leituras_silver"]
    log.info("silver gravada", extra={"dados": {"dt": args.dt, "origem": origem, "destino": destino,
                                                **contagens}})
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
