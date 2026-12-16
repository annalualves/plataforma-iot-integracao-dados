"""Dashboard da camada Gold (Streamlit).

Lê as tabelas Parquet do bucket gold no RustFS (comum/lake.py) e mostra, para o dia escolhido:
indicadores gerais, leituras por status ao longo do dia, disponibilidade dos sensores,
ranking de saúde das máquinas e anomalias injetadas pelo simulador.
A página "Alertas" (pages/1_Alertas.py) mostra os alertas do streaming pela API.

Uso:
    docker compose --profile painel up -d      ->  http://localhost:8501
"""
from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from comum import config
from comum.lake import dias_disponiveis, ler_tabela

CORES_STATUS = alt.Scale(domain=["ok", "warning", "error"], range=["#2e9e6b", "#e0a526", "#d1495b"])

st.set_page_config(page_title="Plataforma IoT — Gold", layout="wide")


@st.cache_data(ttl=60)
def dias() -> list[str]:
    return dias_disponiveis(config.BUCKET_GOLD, "resumo_linha_hora")


@st.cache_data(ttl=60)
def tabela(nome: str, dt: str) -> pd.DataFrame:
    try:
        return ler_tabela(config.BUCKET_GOLD, nome, dt)
    except (FileNotFoundError, OSError):
        return pd.DataFrame()


st.title("Plataforma IoT — camada Gold")
st.caption("Fábrica simulada: 2 linhas, 10 máquinas, 50 sensores. Dados gerados pelo pipeline "
           "Bronze → Silver → Gold (Spark + Airflow). Horários em UTC.")

disponiveis = dias()
if not disponiveis:
    st.warning("A Gold ainda está vazia. Rode a DAG `pipeline_medalhao` no Airflow (perfil `pipeline`).")
    st.stop()

with st.sidebar:
    dt = st.selectbox("Dia (UTC)", disponiveis)
    linhas_sel = st.multiselect("Linhas", ["L1", "L2"], default=["L1", "L2"])
    if st.button("Recarregar dados"):
        st.cache_data.clear()

resumo = tabela("resumo_linha_hora", dt)
metricas = tabela("metricas_sensor_hora", dt)
saude = tabela("saude_maquina_dia", dt)
anomalias = tabela("anomalias_injetadas_hora", dt)

resumo = resumo[resumo["linha_id"].isin(linhas_sel)]
metricas = metricas[metricas["linha_id"].isin(linhas_sel)]
saude = saude[saude["linha_id"].isin(linhas_sel)]
if not anomalias.empty:
    anomalias = anomalias[anomalias["linha_id"].isin(linhas_sel)]

# ------------------------------------------------------------------ indicadores
total = int(resumo["leituras"].sum())
fora = int(resumo["n_warning"].sum() + resumo["n_error"].sum())
c1, c2, c3, c4 = st.columns(4)
c1.metric("Leituras no dia", f"{total:,}".replace(",", "."))
c2.metric("Fora do normal", f"{100 * fora / total:.2f}%" if total else "—",
          help="Leituras com status warning ou error")
c3.metric("Disponibilidade média", f"{100 * metricas['disponibilidade'].mean():.1f}%" if len(metricas) else "—",
          help="Leituras recebidas / rodadas do simulador, média por sensor e hora")
c4.metric("Sensores ativos", int(metricas["sensor_id"].nunique()) if len(metricas) else 0)

# ------------------------------------------------------------- status por hora
st.subheader("Leituras por status ao longo do dia")
por_status = resumo[["hora", "linha_id", "n_ok", "n_warning", "n_error"]].melt(
    id_vars=["hora", "linha_id"], var_name="status", value_name="leituras")
por_status["status"] = por_status["status"].str.removeprefix("n_")
st.altair_chart(
    alt.Chart(por_status).mark_bar().encode(
        x=alt.X("hora:O", title="Hora (UTC)"),
        y=alt.Y("leituras:Q", title="Leituras"),
        color=alt.Color("status:N", scale=CORES_STATUS, title="Status"),
        column=alt.Column("linha_id:N", title="Linha"),
        tooltip=["linha_id", "hora", "status", "leituras"],
    ).properties(height=260, width=380),
)
fora_por_hora = resumo.assign(pct_fora=resumo["pct_warning"] + resumo["pct_error"])
st.altair_chart(
    alt.Chart(fora_por_hora).mark_line(point=True).encode(
        x=alt.X("hora:O", title="Hora (UTC)"),
        y=alt.Y("pct_fora:Q", title="% fora do normal"),
        color=alt.Color("linha_id:N", title="Linha"),
        tooltip=["linha_id", "hora", alt.Tooltip("pct_fora:Q", format=".2f")],
    ).properties(height=220),
    width="stretch",
)

# ------------------------------------------------- disponibilidade e saúde
esq, dir_ = st.columns([3, 2])
with esq:
    st.subheader("Disponibilidade por sensor e hora")
    st.caption("A hora corrente ainda está sendo ingerida e pode aparecer com disponibilidade menor.")
    st.altair_chart(
        alt.Chart(metricas).mark_rect().encode(
            x=alt.X("hora:O", title="Hora (UTC)"),
            y=alt.Y("sensor_id:N", title=None, sort="ascending"),
            color=alt.Color("disponibilidade:Q", title="Disponib.",
                            scale=alt.Scale(scheme="redyellowgreen", domain=[0.9, 1.0], clamp=True)),
            tooltip=["sensor_id", "hora", alt.Tooltip("disponibilidade:Q", format=".1%"), "leituras"],
        ).properties(height=max(300, 17 * metricas["sensor_id"].nunique())),
        width="stretch",
    )
with dir_:
    st.subheader("Saúde das máquinas")
    st.altair_chart(
        alt.Chart(saude).mark_bar().encode(
            x=alt.X("pct_fora_do_normal:Q", title="% leituras fora do normal"),
            y=alt.Y("maquina_id:N", sort="-x", title=None),
            color=alt.Color("pior_status:N", scale=CORES_STATUS, title="Pior status"),
            tooltip=["maquina_id", "tipo_maquina", "leituras", "n_fora_do_normal",
                     alt.Tooltip("pct_fora_do_normal:Q", format=".2f"), "ranking"],
        ).properties(height=320),
        width="stretch",
    )
    st.subheader("Anomalias injetadas (gabarito)")
    if anomalias.empty:
        st.info("Nenhuma anomalia injetada neste dia.")
    else:
        st.altair_chart(
            alt.Chart(anomalias).mark_bar().encode(
                x=alt.X("sum(leituras):Q", title="Leituras com anomalia"),
                y=alt.Y("anomalia_injetada:N", title=None),
                color=alt.Color("linha_id:N", title="Linha"),
                tooltip=["anomalia_injetada", "linha_id", "sum(leituras)"],
            ).properties(height=160),
            width="stretch",
        )

# ---------------------------------------------------------- detalhe por sensor
st.subheader("Métricas por sensor e hora")
sensor = st.selectbox("Sensor", sorted(metricas["sensor_id"].unique()))
detalhe = metricas[metricas["sensor_id"] == sensor].sort_values("hora")
st.altair_chart(
    alt.layer(
        alt.Chart(detalhe).mark_area(opacity=0.25).encode(
            x=alt.X("hora:O", title="Hora (UTC)"), y=alt.Y("valor_min:Q", title=None), y2="valor_max:Q"),
        alt.Chart(detalhe).mark_line(point=True).encode(
            x="hora:O", y=alt.Y("valor_medio:Q", title=f"Valor ({detalhe['unidade'].iloc[0]})"),
            tooltip=["hora", "valor_min", "valor_medio", "valor_max", "n_warning", "n_error"]),
    ).properties(height=240),
    width="stretch",
)
st.dataframe(
    detalhe[["hora", "leituras", "valor_min", "valor_medio", "valor_max", "desvio_padrao",
             "n_warning", "n_error", "disponibilidade"]],
    hide_index=True, width="stretch",
)
