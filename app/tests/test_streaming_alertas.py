"""Teste do job de streaming com o Spark de verdade, trocando o Kafka por uma origem de arquivos.

A mesma transformação do job (leituras_validas -> montar_alertas / montar_janelas) roda
como consulta de streaming com trigger(availableNow=True): processa o que existe e para.
"""
import json
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pyarrow")

from comum.catalogo import carregar_catalogo  # noqa: E402
from spark.streaming_alertas import leituras_validas, montar_alertas, montar_janelas  # noqa: E402

T0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
SENSORES = {s["id"]: s for s in carregar_catalogo()["sensores"]}


def _msg(sensor_id, segundo, valor):
    s = SENSORES[sensor_id]
    ts = (T0 + timedelta(seconds=segundo)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {"versao_schema": 1, "evento_id": f"{sensor_id}:{segundo}", "sensor_id": sensor_id,
            "maquina_id": s["maquina_id"], "linha_id": s["linha_id"], "setor": s["setor"], "tipo": s["tipo"],
            "valor": valor, "unidade": s["unidade"],
            "status": "error" if valor >= s["limites"]["error"] else "ok", "ts": ts, "anomalia_injetada": None}


def _normal(sensor_id, i):
    s = SENSORES[sensor_id]
    return round(s["media"] + (0.3 if i % 2 else -0.3) * s["desvio"], 3)


def _cenario():
    """Três sensores: um com pico, um travado e um que some por 20 s. Mais uma mensagem inválida."""
    pico, travado, ausente = "S-L1-M01-TEMP", "S-L1-M02-PRES", "S-L2-M03-UMID"
    msgs = []
    for i in range(36):
        # pico no segundo 12; nos outros, valores normais
        valor_pico = round(SENSORES[pico]["limites"]["error"] * 1.2, 3) if i == 12 else _normal(pico, i)
        msgs.append(_msg(pico, i, valor_pico))
        # travado do segundo 12 ao 23
        msgs.append(_msg(travado, i, 6.111 if 12 <= i < 24 else _normal(travado, i)))
        # ausente: nenhuma leitura do segundo 12 ao 31 (20 s)
        if not 12 <= i < 32:
            msgs.append(_msg(ausente, i, _normal(ausente, i)))
    linhas = [json.dumps({"valor": json.dumps(m)}) for m in msgs]
    linhas.append(json.dumps({"valor": "isto nao e json"}))
    return linhas


def _rodar(spark, tmp_path, montar, modo="append", linhas=None):
    entrada = tmp_path / "entrada"
    entrada.mkdir()
    (entrada / "lote.json").write_text("\n".join(linhas or _cenario()) + "\n", encoding="utf-8")
    coletado = []
    stream = spark.readStream.schema("valor string").json(str(entrada))
    consulta = (montar(leituras_validas(stream)).writeStream.outputMode(modo)
                .foreachBatch(lambda df, _id: coletado.extend(r.asDict() for r in df.collect()))
                .option("checkpointLocation", str(tmp_path / "checkpoint"))
                .trigger(availableNow=True).start())
    consulta.awaitTermination(180)
    assert consulta.exception() is None
    return coletado


def test_streaming_detecta_pico_travado_e_ausente(spark, tmp_path):
    alertas = _rodar(spark, tmp_path, montar_alertas)
    tipos = sorted((a["sensor_id"], a["anomalia"]) for a in alertas)
    assert tipos == [("S-L1-M01-TEMP", "pico"), ("S-L1-M02-PRES", "travado"), ("S-L2-M03-UMID", "ausente")]
    ausente = next(a for a in alertas if a["anomalia"] == "ausente")
    assert ausente["ts_inicio"] == "2026-12-01T10:00:11.000Z"
    assert all(a["detectado_em"] and a["linha_id"] and a["maquina_id"] for a in alertas)


def test_streaming_conta_leituras_por_janela_de_um_minuto(spark, tmp_path):
    janelas = _rodar(spark, tmp_path, montar_janelas, modo="update")
    # no modo update a última contagem de cada janela é a que vale
    final = {}
    for j in janelas:
        final[(j["minuto"], j["linha_id"], j["status"])] = j["leituras"]
    assert final[("202612011000", "L1", "ok")] == 35 + 36
    assert final[("202612011000", "L1", "error")] == 1
    assert final[("202612011000", "L2", "ok")] == 16
    assert sum(final.values()) == 36 + 36 + 16          # a mensagem inválida não entra


def test_sensor_que_some_e_nao_volta_e_detectado_pelo_timeout(spark, tmp_path):
    """O sensor para no segundo 5 e não volta; os outros seguem até o 40. A marca d'água
    avança com as leituras dos outros e o timeout por tempo de evento dispara."""
    some, segue = "S-L2-M03-UMID", "S-L1-M01-TEMP"
    msgs = [_msg(segue, i, _normal(segue, i)) for i in range(41)]
    msgs += [_msg(some, i, _normal(some, i)) for i in range(6)]
    alertas = _rodar(spark, tmp_path, montar_alertas, linhas=[json.dumps({"valor": json.dumps(m)}) for m in msgs])
    assert [(a["sensor_id"], a["anomalia"], a["ts_inicio"]) for a in alertas] == [
        (some, "ausente", "2026-12-01T10:00:05.000Z")]
    assert alertas[0]["valor"] is None
