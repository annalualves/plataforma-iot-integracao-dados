"""API da plataforma IoT (FastAPI): uma porta de entrada única para os dados espalhados nos
cinco armazenamentos (persistência poliglota).

    Redis      último valor, sensores parados, alertas recentes
    Cassandra  histórico de leituras e de alertas
    MongoDB    catálogo de máquinas, sensores e peças
    Neo4j      impacto de falhas no fluxo de produção
    RustFS     tabelas da camada Gold

Documentação interativa: http://localhost:8000/docs
Uso: uvicorn api.main:app --host 0.0.0.0 --port 8000
"""
from __future__ import annotations

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from api.dependencias import cassandra_repo, lake_repo, mongo_repo, neo4j_repo, redis_repo
from api.repositorios import ServicoIndisponivel
from api.rotas import alertas, fabrica, gold, sensores

app = FastAPI(
    title="Plataforma IoT — API",
    version="3.0.0",
    description="Leitura dos dados da fábrica simulada: estado atual, histórico, alertas de anomalia, "
                "catálogo, topologia e indicadores da camada Gold.",
)
app.include_router(sensores.rotas)
app.include_router(alertas.rotas)
app.include_router(fabrica.rotas)
app.include_router(gold.rotas)


@app.exception_handler(ServicoIndisponivel)
def servico_indisponivel(_request: Request, erro: ServicoIndisponivel):
    return JSONResponse(status_code=503, content={
        "detail": str(erro), "servico": erro.servico,
        "dica": "confira se o perfil do docker compose que tem esse serviço está rodando"})


@app.get("/saude", tags=["saúde"], summary="Situação de cada banco")
def saude(r=Depends(redis_repo), c=Depends(cassandra_repo), m=Depends(mongo_repo), n=Depends(neo4j_repo),
          l=Depends(lake_repo)):
    situacao = {}
    for repo in (r, c, m, n, l):
        try:
            situacao[repo.servico] = "ok" if repo.ping() else "indisponivel"
        except ServicoIndisponivel:
            situacao[repo.servico] = "indisponivel"
    geral = "ok" if all(v == "ok" for v in situacao.values()) else "parcial"
    return {"status": geral, "servicos": situacao}
