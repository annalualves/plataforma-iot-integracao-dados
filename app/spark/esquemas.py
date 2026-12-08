"""Schemas explícitos para ler a Bronze no Spark.

O schema do campo `dado` vem do mesmo contrato usado pelo consumidor
(comum/esquema.py), para a Silver aplicar exatamente a mesma regra de validação.
"""
from __future__ import annotations

from comum.esquema import CAMPOS_OBRIGATORIOS


def _tipo_spark(tipo_python):
    from pyspark.sql import types as T

    return {int: T.LongType(), float: T.DoubleType(), str: T.StringType()}[tipo_python]


def esquema_dado():
    from pyspark.sql import types as T

    campos = [T.StructField(nome, _tipo_spark(tipo)) for nome, tipo in CAMPOS_OBRIGATORIOS.items()]
    campos.append(T.StructField("anomalia_injetada", T.StringType()))
    return T.StructType(campos)


def esquema_bronze():
    from pyspark.sql import types as T

    return T.StructType([
        T.StructField("dado", esquema_dado()),
        T.StructField("_kafka", T.StructType([
            T.StructField("topico", T.StringType()),
            T.StructField("particao", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("chave", T.StringType()),
            T.StructField("ts_ms", T.LongType()),
        ])),
        T.StructField("_ingestao_ts", T.StringType()),
        T.StructField("_particionado_por", T.StringType()),
        T.StructField("bruto", T.StringType()),
        T.StructField("_erro_parse", T.StringType()),
    ])
