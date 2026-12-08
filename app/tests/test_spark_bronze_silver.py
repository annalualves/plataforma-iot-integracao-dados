import json
from datetime import timezone

import pytest

pytest.importorskip("pyspark")

from comum.catalogo import carregar_catalogo  # noqa: E402
from spark.bronze_para_silver import transformar  # noqa: E402
from spark.esquemas import esquema_bronze  # noqa: E402

DT = "2026-11-24"


def _leitura(sensor="S-L1-M01-TEMP", ts="2026-11-24T13:00:00.000Z", valor=55.0, status="ok", seq=1, **extra):
    dado = {"versao_schema": 1, "evento_id": f"{sensor}:{seq}", "sensor_id": sensor, "maquina_id": "L1-M01",
            "linha_id": "L1", "setor": "A", "tipo": "temperatura", "valor": valor, "unidade": "C",
            "status": status, "ts": ts, "anomalia_injetada": None}
    dado.update(extra)
    return dado


def _registro(dado, offset, particao=0, ingestao="2026-11-24T13:01:00.000+00:00", bruto=None, erro=None):
    return {"dado": dado, "_kafka": {"topico": "sensores.leituras", "particao": particao, "offset": offset,
                                     "chave": "S", "ts_ms": 1}, "_ingestao_ts": ingestao,
            "_particionado_por": "evento", "bruto": bruto, "_erro_parse": erro}


def _bronze(spark, registros):
    linhas = spark.sparkContext.parallelize([json.dumps(r) for r in registros])
    return spark.read.schema(esquema_bronze()).json(linhas)


def _rodar(spark, registros):
    leituras, quarentena = transformar(spark, _bronze(spark, registros), carregar_catalogo(), DT)
    return leituras.collect(), quarentena.collect()


def test_leitura_valida_vira_linha_tipada_e_enriquecida(spark):
    leituras, quarentena = _rodar(spark, [_registro(_leitura(), 0)])
    assert len(leituras) == 1 and not quarentena
    l = leituras[0]
    assert l.hora == 13 and l.dt == DT and l.valor == 55.0
    assert l.tipo_maquina == "serra_fita" and l.posicao_na_linha == 1
    # o PySpark devolve o timestamp no fuso local do processo; em UTC é 13:00
    assert l.ts.astimezone(timezone.utc).isoformat().startswith("2026-11-24T13:00")


def test_invalidas_vao_para_quarentena_com_motivo(spark):
    registros = [
        _registro(None, 1, bruto="{nao e json", erro="json invalido: x"),
        _registro(_leitura(status="quebrado"), 2),
        _registro({k: v for k, v in _leitura().items() if k != "sensor_id"}, 3),
        _registro(_leitura(ts="ontem"), 4),
    ]
    leituras, quarentena = _rodar(spark, registros)
    assert not leituras
    motivos = {q.kafka_offset: q.motivo for q in quarentena}
    assert motivos[1].startswith("json invalido")
    assert motivos[2] == "status invalido"
    assert motivos[3].endswith("sensor_id")
    assert motivos[4] == "ts nao e ISO 8601"
    assert next(q for q in quarentena if q.kafka_offset == 1).conteudo == "{nao e json"


def test_lote_regravado_nao_duplica(spark):
    # o mesmo offset aparece em dois arquivos da Bronze (lote reprocessado)
    registros = [_registro(_leitura(), 7, ingestao="2026-11-24T13:01:00.000+00:00"),
                 _registro(_leitura(), 7, ingestao="2026-11-24T13:02:00.000+00:00")]
    leituras, _ = _rodar(spark, registros)
    assert len(leituras) == 1
    assert leituras[0].ingestao_ts.minute == 2  # fica a ingestão mais recente


def test_mesma_leitura_em_offsets_diferentes_nao_duplica(spark):
    # reenvio do produtor: mesma leitura (sensor_id, ts) em outro offset
    leituras, _ = _rodar(spark, [_registro(_leitura(), 1), _registro(_leitura(), 9)])
    assert len(leituras) == 1


def test_leituras_distintas_sao_mantidas(spark):
    registros = [_registro(_leitura(ts=f"2026-11-24T13:00:0{i}.000Z", seq=i), i) for i in range(5)]
    registros.append(_registro(_leitura(sensor="S-L1-M01-VIBR"), 10))
    leituras, _ = _rodar(spark, registros)
    assert len(leituras) == 6


def test_quarentena_nao_duplica_lote_regravado(spark):
    invalida = _registro(None, 3, bruto="xx", erro="json invalido: x")
    _, quarentena = _rodar(spark, [invalida, invalida])
    assert len(quarentena) == 1
