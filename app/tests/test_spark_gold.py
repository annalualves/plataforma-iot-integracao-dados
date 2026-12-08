from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from spark.silver_para_gold import agregar  # noqa: E402

COLUNAS = ("dt string, hora int, linha_id string, maquina_id string, tipo_maquina string, sensor_id string, "
           "tipo string, unidade string, valor double, status string, ts timestamp, anomalia_injetada string")


def _silver(spark):
    linhas = []
    # 4 rodadas (ts distintos) na hora 10; o sensor de vibração faltou em uma ("ausente")
    for seg, (temp, st_temp) in enumerate([(50.0, "ok"), (60.0, "ok"), (80.0, "warning"), (90.0, "error")]):
        ts = datetime(2026, 11, 24, 10, 0, seg)
        anomalia = "deriva" if seg >= 2 else None
        linhas.append(("2026-11-24", 10, "L1", "L1-M01", "serra_fita", "S-TEMP", "temperatura", "C",
                       temp, st_temp, ts, anomalia))
        if seg != 1:
            linhas.append(("2026-11-24", 10, "L1", "L1-M01", "serra_fita", "S-VIBR", "vibracao", "mm/s",
                           2.0, "ok", ts, None))
    linhas.append(("2026-11-24", 10, "L2", "L2-M01", "esteira_alimentadora", "S-L2", "pressao", "bar",
                   6.0, "ok", datetime(2026, 11, 24, 10, 0, 0), None))
    return spark.createDataFrame(linhas, COLUNAS)


def test_metricas_por_sensor_e_disponibilidade(spark):
    gold = agregar(_silver(spark))
    m = {r.sensor_id: r for r in gold["metricas_sensor_hora"].collect()}
    temp = m["S-TEMP"]
    assert (temp.leituras, temp.valor_min, temp.valor_max, temp.valor_medio) == (4, 50.0, 90.0, 70.0)
    assert (temp.n_warning, temp.n_error) == (1, 1)
    assert temp.disponibilidade == 1.0
    assert m["S-VIBR"].disponibilidade == 0.75  # 3 de 4 rodadas


def test_resumo_por_linha(spark):
    r = {x.linha_id: x for x in agregar(_silver(spark))["resumo_linha_hora"].collect()}
    l1 = r["L1"]
    assert (l1.leituras, l1.n_ok, l1.n_warning, l1.n_error, l1.sensores_ativos) == (7, 5, 1, 1, 2)
    assert l1.pct_error == round(100 / 7, 3)


def test_saude_ranqueia_maquina_com_mais_problemas_primeiro(spark):
    s = sorted(agregar(_silver(spark))["saude_maquina_dia"].collect(), key=lambda x: x.ranking)
    assert [x.maquina_id for x in s] == ["L1-M01", "L2-M01"]
    assert s[0].pior_status == "error" and s[0].n_fora_do_normal == 2
    assert s[1].pior_status == "ok" and s[1].pct_fora_do_normal == 0.0


def test_anomalias_injetadas(spark):
    a = agregar(_silver(spark))["anomalias_injetadas_hora"].collect()
    assert [(x.linha_id, x.anomalia_injetada, x.leituras, x.sensores) for x in a] == [("L1", "deriva", 2, 1)]
