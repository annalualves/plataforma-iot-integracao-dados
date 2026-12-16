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


# ---------------------------------------------------------------- relatório de qualidade (Entrega 3)
from datetime import datetime, timezone  # noqa: E402

from comum.catalogo import carregar_catalogo  # noqa: E402
from spark.verificacoes import relatorio_qualidade  # noqa: E402

CATALOGO = carregar_catalogo()


def _silver_completa(rodadas=3):
    linhas = []
    for r in range(rodadas):
        ts = pd.Timestamp(f"2026-12-01T10:00:0{r}Z")
        for s in CATALOGO["sensores"]:
            linhas.append({"sensor_id": s["id"], "maquina_id": s["maquina_id"], "linha_id": s["linha_id"],
                           "tipo": s["tipo"], "valor": s["media"], "status": "ok", "ts": ts})
    return pd.DataFrame(linhas)


def _resultados(silver, quarentena=None, **kw):
    checagens = relatorio_qualidade(silver, quarentena if quarentena is not None else pd.DataFrame(), CATALOGO,
                                    "2026-12-01", **kw)
    return {c["checagem"]: c for c in checagens}


def test_qualidade_ok_com_dados_completos():
    r = _resultados(_silver_completa())
    assert all(c["resultado"] == "ok" for c in r.values())
    assert r["completude"]["valor"] == 1.0
    assert "atualidade" not in r   # só é checada no dia de hoje


def test_completude_baixa_falha():
    silver = _silver_completa(rodadas=2)
    silver = silver.iloc[: int(len(silver) * 0.8)]          # 20% das leituras faltando
    assert _resultados(silver)["completude"]["resultado"] == "falha"


def test_faixa_fisica_integridade_e_status():
    silver = _silver_completa()
    silver.loc[0, "valor"] = -500.0                          # fisicamente impossível
    silver.loc[1, "maquina_id"] = "L2-M05"                   # sensor na máquina errada
    silver.loc[2, "status"] = "error"                        # status não bate com o valor
    r = _resultados(silver)
    assert r["faixa_fisica"]["resultado"] == "falha" and r["faixa_fisica"]["valor"] == 1
    assert r["integridade"]["valor"] == 1
    assert r["status_coerente"]["valor"] == 1
    assert r["unicidade"]["resultado"] == "ok"


def test_quarentena_acima_do_limite_falha():
    quarentena = pd.DataFrame({"motivo": ["json invalido"] * 5})
    assert _resultados(_silver_completa(rodadas=2), quarentena)["quarentena"]["resultado"] == "falha"


def test_atualidade_e_so_aviso():
    agora = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc)   # 5 h depois da última leitura
    r = _resultados(_silver_completa(), agora=agora)
    assert r["atualidade"]["resultado"] == "aviso" and r["atualidade"]["severidade"] == "aviso"
