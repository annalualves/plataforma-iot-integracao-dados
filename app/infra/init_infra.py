"""Prepara a infraestrutura da ingestão. Pode rodar várias vezes sem problema.

1. RustFS: cria os buckets bronze, silver e gold
2. Kafka: cria os tópicos sensores.leituras (3 partições, 24 h) e alertas.anomalias (1 partição, 7 dias)
3. Cassandra: cria o keyspace e as tabelas (infra/schema_cassandra.cql)
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

from comum import config
from comum.espera import aguardar
from comum.log import get_logger

log = get_logger("init_infra")
SCHEMA_CQL = Path(__file__).resolve().parent / "schema_cassandra.cql"


def criar_buckets() -> None:
    from ingestao.consumidor_bronze import criar_s3

    s3 = criar_s3()
    existentes = aguardar("rustfs", lambda: {b["Name"] for b in s3.list_buckets().get("Buckets", [])})
    for bucket in config.BUCKETS:
        if bucket in existentes:
            log.info("bucket ja existe", extra={"dados": {"bucket": bucket}})
        else:
            s3.create_bucket(Bucket=bucket)
            log.info("bucket criado", extra={"dados": {"bucket": bucket}})


# tópico: (partições, retenção em horas)
TOPICOS = {
    config.TOPICO_LEITURAS: (3, 24),
    config.TOPICO_ALERTAS: (1, 7 * 24),   # poucos eventos; guardados por uma semana
}


def criar_topicos() -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    existentes = aguardar("kafka", lambda: admin.list_topics(timeout=10).topics)
    novos = []
    for topico, (particoes, horas) in TOPICOS.items():
        if topico in existentes:
            log.info("topico ja existe", extra={"dados": {"topico": topico}})
        else:
            novos.append(NewTopic(topico, num_partitions=particoes, replication_factor=1,
                                  config={"retention.ms": str(horas * 3600 * 1000)}))
    if not novos:
        return
    for topico, futuro in admin.create_topics(novos).items():
        futuro.result()
        log.info("topico criado", extra={"dados": {"topico": topico, "particoes": TOPICOS[topico][0]}})


def comandos_cql(texto: str) -> list[str]:
    sem_comentarios = re.sub(r"--[^\n]*", "", texto)
    return [c.strip() for c in sem_comentarios.split(";") if c.strip()]


def criar_schema_cassandra() -> None:
    from cassandra.cluster import Cluster

    def conectar():
        # um Cluster novo a cada tentativa: o driver não reaproveita bem uma conexão que falhou
        return Cluster([config.CASSANDRA_HOST]).connect()

    sessao = aguardar("cassandra", conectar, tentativas=60, intervalo=5)
    for cmd in comandos_cql(SCHEMA_CQL.read_text(encoding="utf-8")):
        sessao.execute(cmd, timeout=60)
    tabelas = [r.table_name for r in sessao.execute(
        "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s", [config.CASSANDRA_KEYSPACE])]
    log.info("schema do cassandra pronto", extra={"dados": {"keyspace": config.CASSANDRA_KEYSPACE,
                                                           "tabelas": tabelas}})
    sessao.cluster.shutdown()


def main() -> int:
    criar_buckets()
    criar_topicos()
    criar_schema_cassandra()
    log.info("infraestrutura pronta")
    return 0


if __name__ == "__main__":
    sys.exit(main())
