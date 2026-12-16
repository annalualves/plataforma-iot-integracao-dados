from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from api.dependencias import catalogo, mongo_repo, neo4j_repo

rotas = APIRouter(tags=["fábrica"])


@rotas.get("/maquinas/{maquina_id}", summary="Máquina com seus sensores e peças (MongoDB)")
def maquina(maquina_id: str, repo=Depends(mongo_repo), cat=Depends(catalogo)):
    if maquina_id not in cat["maquinas"]:
        raise HTTPException(404, f"máquina {maquina_id} não existe no catálogo")
    doc = repo.maquina(maquina_id)
    if doc is None:
        raise HTTPException(404, f"máquina {maquina_id} não foi carregada no MongoDB (rode a carga-catalogo)")
    return doc


@rotas.get("/maquinas/{maquina_id}/impacto", summary="Máquinas afetadas em sequência se esta parar (Neo4j)")
def impacto_maquina(maquina_id: str, niveis: int = Query(3, ge=1, le=5), repo=Depends(neo4j_repo),
                    cat=Depends(catalogo)):
    if maquina_id not in cat["maquinas"]:
        raise HTTPException(404, f"máquina {maquina_id} não existe no catálogo")
    return {"maquina": maquina_id, "niveis": niveis, "impactadas": repo.impacto_maquina(maquina_id, niveis)}


@rotas.get("/pecas/{peca_id}/impacto", summary="Máquinas que usam a peça e as afetadas em seguida (Neo4j)")
def impacto_peca(peca_id: str, niveis: int = Query(3, ge=1, le=5), repo=Depends(neo4j_repo),
                 cat=Depends(catalogo)):
    if peca_id not in cat["pecas"]:
        raise HTTPException(404, f"peça {peca_id} não existe no catálogo")
    return {"peca": peca_id, "niveis": niveis, "maquinas": repo.impacto_peca(peca_id, niveis)}
