"""Página de alertas do painel, rodada com o AppTest do Streamlit e a API simulada."""
import httpx
import pytest

pytest.importorskip("streamlit")

from streamlit.testing.v1 import AppTest  # noqa: E402

PAGINA = "../painel/pages/1_Alertas.py"   # relativo a este arquivo
ALERTA = {"sensor_id": "S-L1-M01-TEMP", "maquina_id": "L1-M01", "linha_id": "L1", "tipo": "temperatura",
          "anomalia": "pico", "ts_inicio": "2026-12-01T10:00:12.000Z", "valor": 99.0, "detalhe": "x",
          "detectado_em": "2026-12-01T10:00:15.000Z"}
RESPOSTAS = {
    "/alertas/recentes": [ALERTA, {**ALERTA, "anomalia": "ausente", "valor": None}],
    # horários como o Cassandra devolve: sem fração quando o milissegundo é zero
    "/alertas": {"linha": "L1", "dia": "2026-12-01", "alertas": [
        {**ALERTA, "ts_inicio": "2026-12-01T10:00:12.250000"}, {**ALERTA, "ts_inicio": "2026-12-01T10:00:13"}]},
    "/gold/avaliacao_alertas": {"dados": [
        {"anomalia": "pico", "episodios": 10, "detectados": 9, "recall": 0.9, "alertas": 9,
         "alertas_corretos": 9, "precisao": 1.0, "atraso_mediano_s": 5.0}]},
    "/gold/qualidade_dados": {"dados": [
        {"checagem": "completude", "resultado": "ok", "valor": 0.99, "limite": ">= 90%", "detalhe": ""}]},
}


def _api_falsa(url, params=None, timeout=None):
    caminho = url.split("8000", 1)[1]
    return httpx.Response(200, json=RESPOSTAS[caminho])


def _api_fora(url, params=None, timeout=None):
    raise httpx.ConnectError("recusada")


def test_pagina_mostra_alertas_e_metricas(monkeypatch):
    monkeypatch.setattr(httpx, "get", _api_falsa)
    at = AppTest.from_file(PAGINA, default_timeout=30).run()
    assert not at.exception and not at.error
    assert {m.label: m.value for m in at.metric} == {"Pico": "1", "Travado": "0", "Deriva": "0", "Ausente": "1"}
    assert len(at.dataframe) == 3


def test_pagina_avisa_quando_a_api_esta_fora(monkeypatch):
    monkeypatch.setattr(httpx, "get", _api_fora)
    at = AppTest.from_file(PAGINA, default_timeout=30).run()
    assert not at.exception
    assert at.error and "API fora do ar" in at.error[0].value
