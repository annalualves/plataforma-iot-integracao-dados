"""Verificações de qualidade da Silver e da Gold, rodadas pela DAG depois de cada job.

Falham (código de saída 1) quando:
  - silver: a partição do dia está vazia, há leitura duplicada por (sensor_id, ts),
    há campo obrigatório nulo ou status fora de {ok, warning, error};
  - gold: alguma das tabelas está vazia para o dia, ou a disponibilidade sai de [0, 1];
  - qualidade (Entrega 3): alguma checagem de severidade "erro" do relatório de qualidade
    falhou. O relatório completo (uma linha por checagem, com valor medido e limite) é
    gravado em gold/qualidade_dados/dt=.../, para a API e o painel.

Checagens do relatório de qualidade (sobre a Silver do dia):
  completude          leituras recebidas / (rodadas do simulador x sensores do catálogo) >= 90%
  unicidade           nenhuma leitura repetida por (sensor_id, ts)
  faixa_fisica        valores dentro da faixa física possível de cada tipo de sensor
  integridade         todo sensor existe no catálogo e pertence à máquina e linha informadas
  status_coerente     o status bate com os limites do catálogo (mesma regra do simulador)
  quarentena          registros rejeitados <= 1% do total
  atualidade (aviso)  só para o dia de hoje: última leitura há menos de 2 h

Usa pyarrow (comum/lake.py), sem Spark: são leituras pequenas e rápidas.

Uso:
    python -m spark.verificacoes --camada silver --dt 2026-12-08
    python -m spark.verificacoes --camada qualidade --dt 2026-12-08
"""
from __future__ import annotations

import argparse
import sys

from datetime import datetime, timezone

from comum import config
from comum.catalogo import carregar_catalogo
from comum.lake import gravar_tabela, ler_tabela
from comum.log import get_logger

log = get_logger("verificacoes")

TABELA_LEITURAS = "leituras"  # igual a spark.bronze_para_silver.TABELA_LEITURAS, sem importar o pyspark
TABELAS_GOLD = ("metricas_sensor_hora", "resumo_linha_hora", "saude_maquina_dia", "anomalias_injetadas_hora")
OBRIGATORIAS_SILVER = ("evento_id", "sensor_id", "maquina_id", "linha_id", "tipo", "valor", "status", "ts")


def problemas_silver(df) -> list[str]:
    if df.empty:
        return ["silver vazia"]
    problemas = []
    duplicadas = int(df.duplicated(subset=["sensor_id", "ts"]).sum())
    if duplicadas:
        problemas.append(f"{duplicadas} leituras duplicadas por (sensor_id, ts)")
    for coluna in OBRIGATORIAS_SILVER:
        nulos = int(df[coluna].isna().sum())
        if nulos:
            problemas.append(f"{nulos} nulos em {coluna}")
    fora = int((~df["status"].isin(["ok", "warning", "error"])).sum())
    if fora:
        problemas.append(f"{fora} status invalidos")
    return problemas


def problemas_gold(tabelas: dict) -> list[str]:
    problemas = [f"{nome} vazia" for nome, df in tabelas.items() if df.empty and nome != "anomalias_injetadas_hora"]
    metricas = tabelas.get("metricas_sensor_hora")
    if metricas is not None and not metricas.empty:
        fora = int(((metricas["disponibilidade"] < 0) | (metricas["disponibilidade"] > 1)).sum())
        if fora:
            problemas.append(f"{fora} linhas com disponibilidade fora de [0, 1]")
    return problemas


TABELA_QUARENTENA = "quarentena"
TABELA_QUALIDADE = "qualidade_dados"
# faixa física possível por tipo (fora dela é erro de medição, não anomalia)
FAIXAS_FISICAS = {"temperatura": (-40.0, 200.0), "vibracao": (0.0, 50.0), "pressao": (0.0, 20.0),
                  "umidade": (0.0, 100.0), "corrente": (0.0, 100.0)}
COMPLETUDE_MIN = 0.90
QUARENTENA_MAX = 0.01
ATUALIDADE_MAX_S = 2 * 3600


def _checagem(nome, ok, valor, limite, severidade="erro", detalhe=""):
    return {"checagem": nome, "resultado": "ok" if ok else ("falha" if severidade == "erro" else "aviso"),
            "severidade": severidade, "valor": None if valor is None else float(valor), "limite": limite,
            "detalhe": detalhe}


def relatorio_qualidade(silver, quarentena, catalogo: dict, dt: str, agora: datetime | None = None) -> list[dict]:
    """Checagens de qualidade da Silver de um dia. Devolve uma linha por checagem."""
    import pandas as pd

    from simulador.gerador import classificar_status

    if silver.empty:
        return [_checagem("completude", False, 0, f">= {COMPLETUDE_MIN:.0%}", detalhe="silver vazia")]
    sensores = {s["id"]: s for s in catalogo["sensores"]}
    checagens = []

    rodadas = silver["ts"].nunique()
    completude = len(silver) / (rodadas * len(sensores))
    checagens.append(_checagem("completude", completude >= COMPLETUDE_MIN, round(completude, 4),
                               f">= {COMPLETUDE_MIN:.0%}", detalhe=f"{len(silver)} leituras em {rodadas} rodadas"))

    duplicadas = int(silver.duplicated(subset=["sensor_id", "ts"]).sum())
    checagens.append(_checagem("unicidade", duplicadas == 0, duplicadas, "0"))

    faixa = silver["tipo"].map(FAIXAS_FISICAS)
    fora = silver[[not (isinstance(f, tuple) and f[0] <= v <= f[1]) for f, v in zip(faixa, silver["valor"])]]
    checagens.append(_checagem("faixa_fisica", fora.empty, len(fora), "0",
                               detalhe=", ".join(sorted(fora["sensor_id"].unique())[:5])))

    esperado = silver["sensor_id"].map(lambda sid: (sensores[sid]["maquina_id"], sensores[sid]["linha_id"])
                                       if sid in sensores else None)
    informado = list(zip(silver["maquina_id"], silver["linha_id"]))
    inconsistentes = sum(1 for e, i in zip(esperado, informado) if e != i)
    checagens.append(_checagem("integridade", inconsistentes == 0, inconsistentes, "0",
                               detalhe="sensor fora do catálogo ou com máquina/linha diferente"))

    recalculado = [classificar_status(v, sensores[sid]["limites"]) if sid in sensores else None
                   for sid, v in zip(silver["sensor_id"], silver["valor"])]
    divergentes = int((pd.Series(recalculado, index=silver.index) != silver["status"]).sum())
    checagens.append(_checagem("status_coerente", divergentes == 0, divergentes, "0"))

    n_quarentena = len(quarentena)
    fracao = n_quarentena / (n_quarentena + len(silver))
    checagens.append(_checagem("quarentena", fracao <= QUARENTENA_MAX, round(fracao, 6), f"<= {QUARENTENA_MAX:.0%}",
                               detalhe=f"{n_quarentena} registros rejeitados"))

    agora = agora or datetime.now(timezone.utc)
    if dt == agora.date().isoformat():
        ultima = pd.Timestamp(silver["ts"].max())
        ultima = ultima.tz_localize("UTC") if ultima.tzinfo is None else ultima
        atraso = (agora - ultima.to_pydatetime()).total_seconds()
        checagens.append(_checagem("atualidade", atraso <= ATUALIDADE_MAX_S, round(atraso), f"<= {ATUALIDADE_MAX_S} s",
                                   severidade="aviso", detalhe="segundos desde a última leitura"))
    return checagens


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Verificações de qualidade das camadas")
    p.add_argument("--camada", choices=["silver", "gold", "qualidade"], required=True)
    p.add_argument("--dt", required=True)
    args = p.parse_args(argv)

    if args.camada == "silver":
        df = ler_tabela(config.BUCKET_SILVER, TABELA_LEITURAS, args.dt)
        problemas, resumo = problemas_silver(df), {"linhas": len(df)}
    elif args.camada == "gold":
        tabelas = {nome: _ler_ou_vazio(config.BUCKET_GOLD, nome, args.dt) for nome in TABELAS_GOLD}
        problemas, resumo = problemas_gold(tabelas), {n: len(df) for n, df in tabelas.items()}
    else:
        import pandas as pd

        checagens = relatorio_qualidade(ler_tabela(config.BUCKET_SILVER, TABELA_LEITURAS, args.dt),
                                        _ler_ou_vazio(config.BUCKET_SILVER, TABELA_QUARENTENA, args.dt),
                                        carregar_catalogo(), args.dt)
        gravar_tabela(config.BUCKET_GOLD, TABELA_QUALIDADE, args.dt, pd.DataFrame(checagens))
        problemas = [f"{c['checagem']}: {c['valor']} (limite {c['limite']})" for c in checagens
                     if c["resultado"] == "falha"]
        resumo = {c["checagem"]: c["resultado"] for c in checagens}

    dados = {"camada": args.camada, "dt": args.dt, "resumo": resumo, "problemas": problemas}
    if problemas:
        log.error("verificacao falhou", extra={"dados": dados})
        return 1
    log.info("verificacao ok", extra={"dados": dados})
    return 0


def _ler_ou_vazio(bucket: str, tabela: str, dt: str):
    import pandas as pd

    try:
        return ler_tabela(bucket, tabela, dt)
    except (FileNotFoundError, OSError):
        return pd.DataFrame()


if __name__ == "__main__":
    sys.exit(main())
