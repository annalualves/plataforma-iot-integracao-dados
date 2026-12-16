"""Página de alertas do painel: consome a API da plataforma (api/main.py).

Mostra os alertas do streaming (Redis e Cassandra) e a qualidade da detecção e dos dados
(Gold), tudo pelos endpoints da API, não direto nos bancos.

Precisa da API no ar (sobe com o perfil "ingestao"). Endereço em API_URL.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

import altair as alt
import httpx
import pandas as pd
import streamlit as st

API_URL = os.environ.get("API_URL", "http://localhost:8000")
CORES_ANOMALIA = alt.Scale(domain=["pico", "travado", "deriva", "ausente"],
                           range=["#d1495b", "#4c78a8", "#e0a526", "#7f7f7f"])

st.set_page_config(page_title="Plataforma IoT — Alertas", layout="wide")


def api(caminho: str, **params):
    """GET na API. Devolve (dados, erro)."""
    try:
        r = httpx.get(f"{API_URL}{caminho}", params=params, timeout=5)
    except httpx.HTTPError as erro:
        return None, f"API fora do ar em {API_URL} ({erro.__class__.__name__}). Suba o perfil ingestao."
    if r.status_code == 200:
        return r.json(), None
    try:
        detalhe = r.json().get("detail")
    except ValueError:
        detalhe = r.text
    return None, f"{r.status_code}: {detalhe}"


st.title("Alertas de anomalia")
st.caption("Detectados em tempo real pelo Spark Structured Streaming (perfil `streaming`) e lidos pela "
           f"API da plataforma (`{API_URL}/docs`). Horários em UTC.")

with st.sidebar:
    minutos = st.slider("Alertas recentes: últimos N minutos", 1, 60, 15)
    linha = st.selectbox("Linha (histórico do dia)", ["L1", "L2"])
    dia = st.date_input("Dia (UTC)", datetime.now(timezone.utc).date()).isoformat()
    st.button("Atualizar")

# ------------------------------------------------------------------ recentes
st.subheader(f"Alertas dos últimos {minutos} minutos")
recentes, erro = api("/alertas/recentes", minutos=minutos)
if erro:
    st.error(erro)
elif not recentes:
    st.info("Nenhum alerta no período. O perfil streaming está rodando?")
else:
    df = pd.DataFrame(recentes)
    contagem = df["anomalia"].value_counts()
    colunas = st.columns(4)
    for coluna, tipo in zip(colunas, ["pico", "travado", "deriva", "ausente"]):
        coluna.metric(tipo.capitalize(), int(contagem.get(tipo, 0)))
    st.dataframe(df[["detectado_em", "anomalia", "sensor_id", "maquina_id", "linha_id", "valor", "detalhe",
                     "ts_inicio"]], hide_index=True, width="stretch")

# --------------------------------------------------------------- histórico
st.subheader(f"Histórico de {linha} em {dia}")
historico, erro = api("/alertas", linha=linha, dia=dia, limite=2000)
if erro:
    st.error(erro)
elif not historico["alertas"]:
    st.info("Nenhum alerta registrado nesse dia.")
else:
    h = pd.DataFrame(historico["alertas"])
    # o Cassandra omite a fração quando o milissegundo é zero: formatos ISO misturados
    h["ts_inicio"] = pd.to_datetime(h["ts_inicio"], format="ISO8601")
    st.altair_chart(
        alt.Chart(h).mark_tick(thickness=3, size=14).encode(
            x=alt.X("ts_inicio:T", title="Início da anomalia (UTC)", scale=alt.Scale(type="utc"),
                    axis=alt.Axis(format="%H:%M")),
            y=alt.Y("maquina_id:N", title=None),
            color=alt.Color("anomalia:N", scale=CORES_ANOMALIA, title="Anomalia"),
            tooltip=["ts_inicio", "sensor_id", "anomalia", "valor", "detalhe"],
        ).properties(height=260),
        width="stretch",
    )

# ---------------------------------------------------- qualidade da detecção
esq, dir_ = st.columns(2)
with esq:
    st.subheader("Qualidade da detecção")
    st.caption("Alertas comparados ao gabarito do simulador pela DAG (`avaliar_alertas`).")
    avaliacao, erro = api("/gold/avaliacao_alertas", dia=dia)
    if erro:
        st.info(f"Sem avaliação para o dia: {erro}")
    else:
        a = pd.DataFrame(avaliacao["dados"])
        metricas = a.melt(id_vars=["anomalia"], value_vars=["recall", "precisao"], var_name="métrica",
                          value_name="valor").dropna()
        metricas["métrica"] = metricas["métrica"].map({"recall": "recall", "precisao": "precisão"})
        st.altair_chart(
            alt.Chart(metricas).mark_bar().encode(
                x=alt.X("valor:Q", title=None, scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(format="%")),
                y=alt.Y("métrica:N", title=None),
                row=alt.Row("anomalia:N", title=None),
                color=alt.Color("métrica:N", legend=None),
                tooltip=["anomalia", "métrica", alt.Tooltip("valor:Q", format=".1%")],
            ).properties(height=40, width=320),
        )
        st.dataframe(a[["anomalia", "episodios", "detectados", "alertas", "alertas_corretos",
                        "atraso_mediano_s"]], hide_index=True, width="stretch")
with dir_:
    st.subheader("Qualidade dos dados")
    st.caption("Checagens da Silver do dia pela DAG (`verificar_qualidade`).")
    qualidade, erro = api("/gold/qualidade_dados", dia=dia)
    if erro:
        st.info(f"Sem relatório para o dia: {erro}")
    else:
        q = pd.DataFrame(qualidade["dados"])
        icone = {"ok": "✅", "aviso": "⚠️", "falha": "❌"}
        q.insert(0, "", q["resultado"].map(icone))
        st.dataframe(q[["", "checagem", "valor", "limite", "detalhe"]], hide_index=True, width="stretch")
