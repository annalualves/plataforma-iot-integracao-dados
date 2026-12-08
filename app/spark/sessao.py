"""SparkSession configurada para ler e gravar no RustFS pela API S3 (s3a://).

O Spark roda em modo local, dentro do container do Airflow (ver ADR 0007). Os
conectores hadoop-aws ficam na imagem pipeline/, então não há download ao rodar.
"""
from __future__ import annotations

from comum import config


def caminho(bucket: str, *partes: str) -> str:
    """Monta um caminho s3a://bucket/parte1/parte2."""
    return "/".join([f"s3a://{bucket}", *[p.strip("/") for p in partes]])


def criar_sessao(nome: str, mestre: str = "local[2]"):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(nome)
        .master(mestre)
        .config("spark.driver.memory", "768m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        # reprocessar um dia sobrescreve só a partição dt daquele dia (idempotência)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", config.S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", config.S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(config.S3_ENDPOINT.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # evita arquivos _SUCCESS e checagens extras que só geram ruído no bucket
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .getOrCreate()
    )
