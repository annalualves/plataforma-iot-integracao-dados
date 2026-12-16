"""Job de streaming (Spark Structured Streaming): alertas de anomalia em tempo real.

Lê o tópico sensores.leituras do Kafka e roda duas consultas contínuas:

1. alertas: detecção com estado por sensor (applyInPandasWithState). Cada sensor
   guarda as últimas leituras e os alertas em aberto (streaming/regras.py). Quando o
   sensor para de enviar, o timeout do estado detecta a anomalia "ausente". O timeout é
   por TEMPO DE EVENTO (watermark de 5 s): o sensor só é dado como ausente quando as
   leituras dos outros já avançaram 8 s além da última dele. Assim, reprocessar dados
   antigos ou parar o simulador inteiro não gera alertas falsos.
   Cada micro-lote de alertas vai para:
     - Kafka, tópico alertas.anomalias (para outros sistemas reagirem);
     - Redis, sorted set alertas:recentes + hash alerta:<sensor>:<anomalia> (estado atual);
     - Cassandra, tabela alertas_por_linha (histórico);
     - RustFS, bronze/alertas/dt=AAAA-MM-DD/*.jsonl, em blocos de 1 minuto (o bloco em
       formação fica na lista alertas:lake:pendentes do Redis e sobrevive a reinícios): entrada da
       avaliação contra o gabarito (spark/avaliar_alertas.py), que roda no perfil pipeline,
       sem Kafka nem Cassandra.

2. janelas: leituras por linha, status e minuto, em janelas de 1 minuto com watermark
   de 30 s (leituras atrasadas até 30 s ainda entram na janela certa). Vai para o Redis,
   hash streaming:linha:<linha>:<AAAAMMDDHHMM>.

Lê o tópico com o prefixo de grupo "alertas", independente do consumidor da Bronze.

Uso (perfil streaming do docker compose):
    spark-submit /opt/app/spark/streaming_alertas.py
"""
from __future__ import annotations

import functools
import json
import os
import sys
import time

from comum import config
from comum.log import get_logger

log = get_logger("streaming_alertas")

TRIGGER = os.environ.get("STREAMING_TRIGGER", "5 seconds")
CHECKPOINT = os.environ.get("STREAMING_CHECKPOINT", "/checkpoints")
TIMEOUT_AUSENTE_MS = 8_000
WATERMARK_ALERTAS = "5 seconds"
TTL_ALERTA_REDIS_S = 3600
TTL_JANELA_REDIS_S = 2 * 3600
PREFIXO_ALERTAS_LAKE = "alertas"
DESCARGA_LAKE_S = 60
CHAVE_PENDENTES_LAKE = "alertas:lake:pendentes"

ESQUEMA_ALERTA = ("sensor_id string, maquina_id string, linha_id string, tipo string, anomalia string, "
                  "ts_inicio string, valor double, detalhe string, detectado_em string")
ESQUEMA_ESTADO = "estado string"

CQL_ALERTA = """
INSERT INTO alertas_por_linha (linha_id, dia, ts_inicio, sensor_id, anomalia, maquina_id, tipo, valor,
                               detalhe, detectado_em)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""


# ------------------------------------------------------------------ transformação
def leituras_validas(bruto):
    """Recebe um DataFrame com a coluna `valor` (texto da mensagem) e devolve as leituras
    válidas, tipadas, com o mesmo contrato e a mesma validação da Silver."""
    from pyspark.sql import functions as F

    from spark.bronze_para_silver import com_motivo
    from spark.esquemas import esquema_dado

    dado = bruto.select(F.from_json(F.col("valor"), esquema_dado()).alias("dado"),
                        F.lit(None).cast("string").alias("_erro_parse"))
    validas = com_motivo(dado).where("motivo is null")
    ts = F.col("dado.ts").cast("timestamp")
    return validas.select(
        *[F.col(f"dado.{c}").alias(c) for c in ("sensor_id", "maquina_id", "linha_id", "tipo", "valor", "status")],
        ts.alias("ts"),
        F.date_format(ts, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("ts_iso"),
    )


@functools.lru_cache(maxsize=1)
def _sensores() -> dict:
    """Catálogo por sensor_id. Carregado uma vez por processo (o driver e cada worker Python)."""
    from comum.catalogo import carregar_catalogo

    return {s["id"]: s for s in carregar_catalogo()["sensores"]}


def detectar(chave, lotes, estado_grupo):
    """Função de estado por sensor (applyInPandasWithState)."""
    import pandas as pd

    from datetime import datetime, timezone

    from streaming.regras import EstadoSensor, agora_iso, ler_ts, processar_leituras, verificar_ausencia

    (sensor_id,) = chave
    sensor = _sensores().get(sensor_id)
    estado = EstadoSensor.de_json(estado_grupo.get[0] if estado_grupo.exists else None)

    marca_d_agua_ms = estado_grupo.getCurrentWatermarkMs()
    if estado_grupo.hasTimedOut:
        relogio = datetime.fromtimestamp(marca_d_agua_ms / 1000, tz=timezone.utc)
        alertas = verificar_ausencia(estado, sensor, relogio) if sensor else []
    else:
        leituras = pd.concat(list(lotes))
        registros = [{"sensor_id": r.sensor_id, "maquina_id": r.maquina_id, "linha_id": r.linha_id,
                      "tipo": r.tipo, "valor": r.valor, "ts": r.ts_iso}
                     for r in leituras.itertuples(index=False)]
        alertas = processar_leituras(estado, registros, sensor) if sensor else []

    estado_grupo.update((estado.para_json(),))
    # dispara quando a marca d'água passar de "última leitura + 8 s" (precisa estar à frente dela)
    ultimo_ms = int(ler_ts(estado.ultimo_ts).timestamp() * 1000) if estado.ultimo_ts else marca_d_agua_ms
    estado_grupo.setTimeoutTimestamp(max(ultimo_ms, marca_d_agua_ms) + TIMEOUT_AUSENTE_MS)
    detectado_em = agora_iso()
    colunas = ["sensor_id", "maquina_id", "linha_id", "tipo", "anomalia", "ts_inicio", "valor", "detalhe"]
    yield pd.DataFrame([{**{c: a[c] for c in colunas}, "detectado_em": detectado_em} for a in alertas],
                       columns=colunas + ["detectado_em"])


def montar_alertas(leituras):
    """Leituras válidas (streaming) -> alertas, com estado por sensor."""
    from pyspark.sql.streaming.state import GroupStateTimeout

    return (leituras.withWatermark("ts", WATERMARK_ALERTAS)
            .select("sensor_id", "maquina_id", "linha_id", "tipo", "valor", "ts", "ts_iso")
            .groupBy("sensor_id")
            .applyInPandasWithState(detectar, ESQUEMA_ALERTA, ESQUEMA_ESTADO, "append",
                                    GroupStateTimeout.EventTimeTimeout))


def montar_janelas(leituras):
    """Contagem de leituras por linha, status e minuto, com watermark de 30 s."""
    from pyspark.sql import functions as F

    return (leituras.withWatermark("ts", "30 seconds")
            .groupBy(F.window("ts", "1 minute"), "linha_id", "status")
            .agg(F.count("*").alias("leituras"))
            .select(F.date_format("window.start", "yyyyMMddHHmm").alias("minuto"), "linha_id", "status",
                    "leituras"))


# ------------------------------------------------------------------ destinos
class Destinos:
    """Conexões usadas no foreachBatch (rodam no driver). Criadas uma vez e reaproveitadas."""

    def __init__(self):
        import redis
        from cassandra.cluster import Cluster

        from comum.espera import aguardar

        self.redis = redis.Redis(host=config.REDIS_HOST, decode_responses=True)
        aguardar("redis", self.redis.ping)
        self.cassandra = aguardar("cassandra", lambda: Cluster([config.CASSANDRA_HOST]).connect(
            config.CASSANDRA_KEYSPACE))
        self.cql_alerta = self.cassandra.prepare(CQL_ALERTA)
        from ingestao.consumidor_bronze import criar_s3

        self.s3 = criar_s3()
        self.ultima_descarga = time.monotonic()

    def gravar_alertas(self, df, lote_id: int) -> None:
        from datetime import datetime

        self.descarregar_lake(lote_id)
        alertas = [r.asDict() for r in df.collect()]
        if not alertas:
            return
        (df.selectExpr("sensor_id AS key", "to_json(struct(*)) AS value")
           .write.format("kafka").option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
           .option("topic", config.TOPICO_ALERTAS).save())

        pipe = self.redis.pipeline(transaction=False)
        for a in alertas:
            membro = f"{a['sensor_id']}|{a['anomalia']}"
            detectado = datetime.fromisoformat(a["detectado_em"].replace("Z", "+00:00"))
            pipe.zadd("alertas:recentes", {membro: detectado.timestamp()})
            pipe.hset(f"alerta:{a['sensor_id']}:{a['anomalia']}",
                      mapping={k: ("" if v is None else v) for k, v in a.items()})
            pipe.expire(f"alerta:{a['sensor_id']}:{a['anomalia']}", TTL_ALERTA_REDIS_S)
            pipe.hincrby("metricas:streaming_alertas", f"alertas_{a['anomalia']}", 1)
            pipe.rpush(CHAVE_PENDENTES_LAKE, json.dumps(a, ensure_ascii=False))
        pipe.hincrby("metricas:streaming_alertas", "lotes_com_alerta", 1)
        pipe.execute()

        for a in alertas:
            inicio = datetime.fromisoformat(a["ts_inicio"].replace("Z", "+00:00"))
            self.cassandra.execute(self.cql_alerta, (
                a["linha_id"], inicio.date(), inicio, a["sensor_id"], a["anomalia"], a["maquina_id"], a["tipo"],
                a["valor"], a["detalhe"], datetime.fromisoformat(a["detectado_em"].replace("Z", "+00:00"))))

        log.info("alertas gravados", extra={"dados": {
            "lote": lote_id, "alertas": len(alertas),
            "por_tipo": _contar(a["anomalia"] for a in alertas)}})

    def descarregar_lake(self, lote_id: int, forcar: bool = False) -> None:
        """Grava os alertas acumulados na Bronze, um arquivo JSONL por dia, a cada minuto.

        Os alertas esperam no Redis, não na memória: se o job cair ou for recriado, a próxima
        descarga leva o que ficou. Só remove da lista depois de gravar no lake.
        """
        if not forcar and time.monotonic() - self.ultima_descarga < DESCARGA_LAKE_S:
            return
        self.ultima_descarga = time.monotonic()
        brutos = self.redis.lrange(CHAVE_PENDENTES_LAKE, 0, -1)
        if not brutos:
            return
        por_dia: dict[str, list[dict]] = {}
        for bruto in brutos:
            a = json.loads(bruto)
            por_dia.setdefault(a["ts_inicio"][:10], []).append(a)
        for dia, itens in por_dia.items():
            chave = f"{PREFIXO_ALERTAS_LAKE}/dt={dia}/alertas-{int(time.time() * 1000)}-lote{lote_id}.jsonl"
            corpo = "".join(json.dumps(a, ensure_ascii=False) + "\n" for a in itens).encode("utf-8")
            self.s3.put_object(Bucket=config.BUCKET_BRONZE, Key=chave, Body=corpo, ContentType="application/x-ndjson")
        self.redis.ltrim(CHAVE_PENDENTES_LAKE, len(brutos), -1)

    def gravar_janelas(self, df, lote_id: int) -> None:
        pipe = self.redis.pipeline(transaction=False)
        for r in df.collect():
            chave = f"streaming:linha:{r.linha_id}:{r.minuto}"
            pipe.hset(chave, r.status, r.leituras)   # modo update: a contagem atual substitui a anterior
            pipe.expire(chave, TTL_JANELA_REDIS_S)
        pipe.execute()


def _contar(itens) -> dict:
    contagem: dict = {}
    for i in itens:
        contagem[i] = contagem.get(i, 0) + 1
    return contagem


# ------------------------------------------------------------------ execução
def ler_kafka(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
            .option("subscribe", config.TOPICO_LEITURAS)
            .option("startingOffsets", "latest")
            .option("groupIdPrefix", "alertas")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 20000)
            .load()
            .selectExpr("CAST(value AS STRING) AS valor"))


def main() -> int:
    from spark.sessao import criar_sessao

    spark = criar_sessao("streaming_alertas")
    spark.conf.set("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
    destinos = Destinos()   # espera Redis e Cassandra; o Kafka, o próprio Spark espera

    leituras = leituras_validas(ler_kafka(spark))
    q_alertas = (montar_alertas(leituras).writeStream.queryName("alertas")
                 .foreachBatch(destinos.gravar_alertas)
                 .option("checkpointLocation", f"{CHECKPOINT}/alertas")
                 .trigger(processingTime=TRIGGER).start())
    q_janelas = (montar_janelas(leituras).writeStream.queryName("janelas").outputMode("update")
                 .foreachBatch(destinos.gravar_janelas)
                 .option("checkpointLocation", f"{CHECKPOINT}/janelas")
                 .trigger(processingTime=TRIGGER).start())
    log.info("streaming iniciado", extra={"dados": {"topico": config.TOPICO_LEITURAS, "trigger": TRIGGER,
                                                    "saida": config.TOPICO_ALERTAS}})

    # um resumo por minuto com o progresso das duas consultas
    while q_alertas.isActive and q_janelas.isActive:
        time.sleep(60)
        progresso = q_alertas.lastProgress or {}
        log.info("progresso", extra={"dados": {
            "leituras_por_segundo": round(progresso.get("processedRowsPerSecond", 0), 1),
            "linhas_no_ultimo_lote": progresso.get("numInputRows"),
            "duracao_lote_ms": (progresso.get("durationMs") or {}).get("triggerExecution"),
            "sensores_com_estado": ((progresso.get("stateOperators") or [{}])[0]).get("numRowsTotal"),
        }})
    destinos.descarregar_lake(-1, forcar=True)   # não perde os alertas ainda não gravados no lake
    erro = q_alertas.exception() or q_janelas.exception()
    if erro:
        log.error("consulta parou com erro", extra={"dados": {"erro": str(erro)[:2000]}})
        return 1
    return 0


if __name__ == "__main__":
    # Importa este arquivo pelo nome do módulo: assim as funções enviadas aos workers Python
    # do Spark (detectar) são serializadas por referência a spark.streaming_alertas, que o
    # worker consegue importar. Rodando direto de __main__, o worker não as encontraria.
    from spark.streaming_alertas import main as principal

    sys.exit(principal())
