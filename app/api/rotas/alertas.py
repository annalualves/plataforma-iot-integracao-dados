from __future__ import annotations

from datetime import date, datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query

from api.dependencias import cassandra_repo, catalogo, redis_repo

rotas = APIRouter(prefix="/alertas", tags=["alertas"])


@rotas.get("/recentes", summary="Alertas detectados nos últimos N minutos (Redis)")
def recentes(minutos: int = Query(10, ge=1, le=60), repo=Depends(redis_repo)):
    alertas = repo.alertas_recentes(minutos)
    for a in alertas:
        a["valor"] = float(a["valor"]) if a.get("valor") not in (None, "") else None
    return alertas


@rotas.get("", summary="Histórico de alertas de uma linha num dia (Cassandra)")
def historico(linha: str, dia: date | None = None, limite: int = Query(200, ge=1, le=5000),
              repo=Depends(cassandra_repo), cat=Depends(catalogo)):
    if linha not in cat["linhas"]:
        raise HTTPException(404, f"linha {linha} não existe (use {', '.join(cat['linhas'])})")
    dia = dia or datetime.now(timezone.utc).date()
    return {"linha": linha, "dia": dia, "alertas": repo.alertas(linha, dia, limite)}
