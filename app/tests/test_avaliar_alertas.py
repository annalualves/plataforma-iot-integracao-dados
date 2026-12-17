from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from spark.avaliar_alertas import (  # noqa: E402
    ESQUEMA_ALERTA, avaliar, episodios_ausente, episodios_injetados, recortar_alertas)

T0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)


def _ts(s):
    return T0 + timedelta(seconds=s)


def _iso(s):
    return _ts(s).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _silver(spark):
    linhas = []
    for s in range(31):
        anomalia = "travado" if 10 <= s <= 20 else "pico" if s == 25 else None
        linhas.append(("A", _ts(s), anomalia))
        if not 6 <= s <= 17:                       # B some do segundo 6 ao 17
            linhas.append(("B", _ts(s), None))
    return spark.createDataFrame(linhas, "sensor_id string, ts timestamp, anomalia_injetada string")


def _alertas(spark, alertas):
    return spark.createDataFrame(
        [(sid, "M", "L1", "t", anomalia, _iso(s), 1.0, "", _iso(s + 3)) for sid, anomalia, s in alertas],
        ESQUEMA_ALERTA)


def test_episodios_do_gabarito(spark):
    silver = _silver(spark)
    injetados = sorted((r.sensor_id, r.anomalia, r.inicio.second, r.fim.second)
                       for r in episodios_injetados(silver).collect())
    assert injetados == [("A", "pico", 25, 25), ("A", "travado", 10, 20)]
    ausentes = [(r.sensor_id, r.inicio.second, r.fim.second) for r in episodios_ausente(silver).collect()]
    assert ausentes == [("B", 5, 18)]


def test_lacuna_de_todos_os_sensores_nao_e_ausente(spark):
    # o simulador inteiro parou: ninguém enviou durante a lacuna
    linhas = [(sid, _ts(s), None) for sid in ("A", "B") for s in list(range(5)) + list(range(30, 35))]
    silver = spark.createDataFrame(linhas, "sensor_id string, ts timestamp, anomalia_injetada string")
    assert episodios_ausente(silver).count() == 0


def test_metricas_por_tipo(spark):
    silver = _silver(spark)
    episodios = episodios_injetados(silver).unionByName(episodios_ausente(silver))
    alertas = _alertas(spark, [("A", "travado", 17), ("A", "pico", 25), ("B", "ausente", 5),
                               ("A", "deriva", 3),          # falso positivo
                               ("A", "pico", 25)])          # repetido (micro-lote reprocessado)
    r = {x.anomalia: x for x in avaliar(episodios, alertas, "2026-12-01").collect()}
    assert (r["travado"].episodios, r["travado"].detectados, r["travado"].recall) == (1, 1, 1.0)
    assert (r["pico"].alertas, r["pico"].precisao) == (1, 1.0)          # o repetido conta uma vez
    assert (r["ausente"].detectados, r["ausente"].precisao) == (1, 1.0)
    assert (r["deriva"].episodios, r["deriva"].alertas, r["deriva"].alertas_corretos) == (0, 1, 0)
    assert r["deriva"].recall is None and r["deriva"].precisao == 0.0
    assert r["travado"].atraso_mediano_s == 3.0


def test_episodio_sem_alerta_reduz_o_recall(spark):
    silver = _silver(spark)
    episodios = episodios_injetados(silver).unionByName(episodios_ausente(silver))
    alertas = _alertas(spark, [("A", "travado", 3), ("A", "pico", 25), ("A", "deriva", 30)])  # travado cedo demais
    r = {x.anomalia: x for x in avaliar(episodios, alertas, "2026-12-01").collect()}
    assert (r["travado"].detectados, r["travado"].recall, r["travado"].precisao) == (0, 0.0, 0.0)
    assert r["ausente"].episodios == 1 and r["ausente"].recall == 0.0


def test_alertas_alem_da_silver_ficam_de_fora(spark):
    """O streaming está à frente do lote: alerta depois da última leitura da Silver não tem gabarito."""
    alertas = _alertas(spark, [("A", "pico", 25), ("A", "pico", 40)])
    assert [r.ts_inicio for r in recortar_alertas(alertas, _silver(spark)).collect()] == [_iso(25)]
