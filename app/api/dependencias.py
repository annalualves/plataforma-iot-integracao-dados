"""Repositórios usados pelas rotas, como dependências do FastAPI.

Nos testes, `app.dependency_overrides` troca cada um por uma versão falsa.
"""
from __future__ import annotations

import functools

from api.repositorios import (RepositorioCassandra, RepositorioLake, RepositorioMongo, RepositorioNeo4j,
                              RepositorioRedis)
from comum.catalogo import carregar_catalogo


@functools.lru_cache(maxsize=1)
def redis_repo() -> RepositorioRedis:
    return RepositorioRedis()


@functools.lru_cache(maxsize=1)
def cassandra_repo() -> RepositorioCassandra:
    return RepositorioCassandra()


@functools.lru_cache(maxsize=1)
def mongo_repo() -> RepositorioMongo:
    return RepositorioMongo()


@functools.lru_cache(maxsize=1)
def neo4j_repo() -> RepositorioNeo4j:
    return RepositorioNeo4j()


@functools.lru_cache(maxsize=1)
def lake_repo() -> RepositorioLake:
    return RepositorioLake()


@functools.lru_cache(maxsize=1)
def catalogo() -> dict:
    """fabrica.json indexado: valida IDs sem consultar banco nenhum."""
    c = carregar_catalogo()
    return {
        "sensores": {s["id"]: s for s in c["sensores"]},
        "maquinas": {m["id"]: m for m in c["maquinas"]},
        "pecas": {p["id"]: p for p in c["pecas"]},
        "linhas": {l["id"]: l for l in c["linhas"]},
    }
