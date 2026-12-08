"""Verificações de qualidade da Silver e da Gold, rodadas pela DAG depois de cada job.

Falham (código de saída 1) quando:
  - silver: a partição do dia está vazia, há leitura duplicada por (sensor_id, ts),
    há campo obrigatório nulo ou status fora de {ok, warning, error};
  - gold: alguma das tabelas está vazia para o dia, ou a disponibilidade sai de [0, 1].

Usa pyarrow (comum/lake.py), sem Spark: são leituras pequenas e rápidas.

Uso:
    python -m spark.verificacoes --camada silver --dt 2026-12-08
"""
from __future__ import annotations

import argparse
import sys

from comum import config
from comum.lake import ler_tabela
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


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Verificações de qualidade das camadas")
    p.add_argument("--camada", choices=["silver", "gold"], required=True)
    p.add_argument("--dt", required=True)
    args = p.parse_args(argv)

    if args.camada == "silver":
        df = ler_tabela(config.BUCKET_SILVER, TABELA_LEITURAS, args.dt)
        problemas, resumo = problemas_silver(df), {"linhas": len(df)}
    else:
        tabelas = {nome: _ler_ou_vazio(config.BUCKET_GOLD, nome, args.dt) for nome in TABELAS_GOLD}
        problemas, resumo = problemas_gold(tabelas), {n: len(df) for n, df in tabelas.items()}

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
