from __future__ import annotations

from enum import Enum

from fastapi import APIRouter, Depends, HTTPException, Query

from api.dependencias import lake_repo

rotas = APIRouter(prefix="/gold", tags=["gold"])


class TabelaGold(str, Enum):
    metricas_sensor_hora = "metricas_sensor_hora"
    resumo_linha_hora = "resumo_linha_hora"
    saude_maquina_dia = "saude_maquina_dia"
    anomalias_injetadas_hora = "anomalias_injetadas_hora"
    avaliacao_alertas = "avaliacao_alertas"
    qualidade_dados = "qualidade_dados"


@rotas.get("/{tabela}", summary="Linhas de uma tabela da Gold num dia (RustFS)")
def gold(tabela: TabelaGold, dia: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
         limite: int = Query(500, ge=1, le=10000), repo=Depends(lake_repo)):
    dias = repo.dias(tabela.value)
    if not dias:
        raise HTTPException(404, f"a tabela {tabela.value} ainda não tem dados (rode a DAG pipeline_medalhao)")
    dia = dia or dias[0]
    if dia not in dias:
        raise HTTPException(404, f"sem dados de {tabela.value} em {dia}; dias disponíveis: {', '.join(dias[:10])}")
    linhas = repo.gold(tabela.value, dia, limite)
    return {"tabela": tabela.value, "dia": dia, "linhas": len(linhas), "dados": linhas}
