import pytest

pd = pytest.importorskip("pandas")

from spark.verificacoes import problemas_gold, problemas_silver  # noqa: E402


def _silver(**alteracoes):
    base = {"evento_id": ["a", "b"], "sensor_id": ["S1", "S1"], "maquina_id": ["M", "M"], "linha_id": ["L1", "L1"],
            "tipo": ["t", "t"], "valor": [1.0, 2.0], "status": ["ok", "error"],
            "ts": pd.to_datetime(["2026-11-24T10:00:00Z", "2026-11-24T10:00:01Z"])}
    base.update(alteracoes)
    return pd.DataFrame(base)


def test_silver_ok():
    assert problemas_silver(_silver()) == []


def test_silver_vazia_duplicada_e_status_invalido():
    assert problemas_silver(pd.DataFrame()) == ["silver vazia"]
    dup = _silver(ts=pd.to_datetime(["2026-11-24T10:00:00Z"] * 2))
    assert any("duplicadas" in p for p in problemas_silver(dup))
    assert any("status" in p for p in problemas_silver(_silver(status=["ok", "x"])))


def test_gold_vazia_e_disponibilidade_invalida():
    metricas = pd.DataFrame({"disponibilidade": [0.5, 1.2]})
    tabelas = {"metricas_sensor_hora": metricas, "resumo_linha_hora": pd.DataFrame(),
               "saude_maquina_dia": pd.DataFrame({"x": [1]}), "anomalias_injetadas_hora": pd.DataFrame()}
    problemas = problemas_gold(tabelas)
    assert "resumo_linha_hora vazia" in problemas
    assert any("disponibilidade" in p for p in problemas)
    assert not any("anomalias" in p for p in problemas)  # dia sem anomalia é normal
