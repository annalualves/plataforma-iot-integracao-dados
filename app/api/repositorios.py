"""Acesso aos bancos usados pela API. Um repositório por banco, com conexão preguiçosa
(só conecta no primeiro uso) e timeout curto: com um perfil desligado, a API responde
503 em ~2 s em vez de travar.

Qualquer falha de conexão vira ServicoIndisponivel, que a API transforma em HTTP 503.
"""
from __future__ import annotations

import functools
from datetime import date, datetime, timezone

from comum import config

TIMEOUT_S = 2


class ServicoIndisponivel(Exception):
    def __init__(self, servico: str, erro: Exception | str):
        super().__init__(f"{servico} indisponível: {str(erro)[:200]}")
        self.servico = servico


def _protegido(servico: str):
    """Decorator: converte erros de conexão do banco em ServicoIndisponivel."""
    def decorar(funcao):
        @functools.wraps(funcao)
        def envolver(*args, **kwargs):
            try:
                return funcao(*args, **kwargs)
            except ServicoIndisponivel:
                raise
            except Exception as erro:  # noqa: BLE001 - cada driver tem as suas exceções de rede
                # (o do Neo4j, por exemplo, lança ValueError quando não resolve o endereço do banco)
                raise ServicoIndisponivel(servico, erro) from erro
        return envolver
    return decorar


class RepositorioRedis:
    servico = "redis"

    def __init__(self, cliente=None):
        self._cliente = cliente

    @property
    def cliente(self):
        if self._cliente is None:
            import redis

            self._cliente = redis.Redis(host=config.REDIS_HOST, decode_responses=True,
                                        socket_connect_timeout=TIMEOUT_S, socket_timeout=TIMEOUT_S)
        return self._cliente

    @_protegido("redis")
    def ping(self) -> bool:
        return bool(self.cliente.ping())

    @_protegido("redis")
    def ultimo_valor(self, sensor_id: str) -> dict:
        return self.cliente.hgetall(f"sensor:{sensor_id}:ultimo")

    @_protegido("redis")
    def sensores_parados(self, segundos: int) -> list[tuple[str, float]]:
        agora = datetime.now(timezone.utc).timestamp()
        return self.cliente.zrangebyscore("sensores:ultimo_visto", "-inf", agora - segundos, withscores=True)

    @_protegido("redis")
    def alertas_recentes(self, minutos: int) -> list[dict]:
        agora = datetime.now(timezone.utc).timestamp()
        membros = self.cliente.zrevrangebyscore("alertas:recentes", "+inf", agora - minutos * 60)
        pipe = self.cliente.pipeline(transaction=False)
        for m in membros:
            sensor_id, anomalia = m.split("|", 1)
            pipe.hgetall(f"alerta:{sensor_id}:{anomalia}")
        return [a for a in pipe.execute() if a]


class RepositorioCassandra:
    servico = "cassandra"

    def __init__(self, sessao=None):
        self._sessao = sessao

    @property
    def sessao(self):
        if self._sessao is None:
            from cassandra.cluster import Cluster

            cluster = Cluster([config.CASSANDRA_HOST], connect_timeout=TIMEOUT_S, control_connection_timeout=TIMEOUT_S)
            self._sessao = cluster.connect(config.CASSANDRA_KEYSPACE)
        return self._sessao

    @_protegido("cassandra")
    def ping(self) -> bool:
        self.sessao.execute("SELECT release_version FROM system.local", timeout=TIMEOUT_S)
        return True

    @_protegido("cassandra")
    def leituras(self, sensor_id: str, dia: date, limite: int) -> list[dict]:
        linhas = self.sessao.execute(
            "SELECT ts, valor, unidade, status FROM leituras_por_sensor WHERE sensor_id = %s AND dia = %s LIMIT %s",
            (sensor_id, dia, limite), timeout=10)
        return [r._asdict() for r in linhas]

    @_protegido("cassandra")
    def alertas(self, linha_id: str, dia: date, limite: int) -> list[dict]:
        linhas = self.sessao.execute(
            "SELECT ts_inicio, sensor_id, anomalia, maquina_id, tipo, valor, detalhe, detectado_em "
            "FROM alertas_por_linha WHERE linha_id = %s AND dia = %s LIMIT %s",
            (linha_id, dia, limite), timeout=10)
        return [r._asdict() for r in linhas]


class RepositorioMongo:
    servico = "mongodb"

    def __init__(self, db=None):
        self._db = db

    @property
    def db(self):
        if self._db is None:
            from pymongo import MongoClient

            self._db = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=TIMEOUT_S * 1000)[config.MONGO_DB]
        return self._db

    @_protegido("mongodb")
    def ping(self) -> bool:
        self.db.command("ping")
        return True

    @_protegido("mongodb")
    def maquina(self, maquina_id: str) -> dict | None:
        doc = self.db.maquinas.find_one({"_id": maquina_id})
        if doc is None:
            return None
        doc["id"] = doc.pop("_id")
        doc["pecas"] = [{"id": p.pop("_id"), **p} for p in self.db.pecas.find({"_id": {"$in": doc.get("pecas_ids", [])}})]
        return doc


class RepositorioNeo4j:
    servico = "neo4j"

    def __init__(self, driver=None):
        self._driver = driver

    @property
    def driver(self):
        if self._driver is None:
            from neo4j import GraphDatabase

            self._driver = GraphDatabase.driver(config.NEO4J_URI, auth=(config.NEO4J_USER, config.NEO4J_PASSWORD),
                                                connection_timeout=TIMEOUT_S, max_transaction_retry_time=TIMEOUT_S)
        return self._driver

    @_protegido("neo4j")
    def ping(self) -> bool:
        self.driver.verify_connectivity()
        return True

    @_protegido("neo4j")
    def impacto_maquina(self, maquina_id: str, niveis: int) -> list[dict]:
        # o tamanho do caminho não pode ser parâmetro no Cypher; `niveis` já vem validado (1 a 5)
        cypher = (f"MATCH caminho = (:Maquina {{id: $id}})-[:ALIMENTA*1..{int(niveis)}]->(d:Maquina) "
                  "RETURN d.id AS maquina, d.tipo AS tipo, min(length(caminho)) AS distancia "
                  "ORDER BY distancia, maquina")
        with self.driver.session() as s:
            return s.run(cypher, id=maquina_id).data()

    @_protegido("neo4j")
    def impacto_peca(self, peca_id: str, niveis: int) -> list[dict]:
        cypher = ("MATCH (:Peca {id: $id})<-[:USA_PECA]-(m:Maquina) "
                  f"OPTIONAL MATCH (m)-[:ALIMENTA*1..{int(niveis)}]->(d:Maquina) "
                  "RETURN m.id AS usa_a_peca, collect(DISTINCT d.id) AS impactadas_em_seguida ORDER BY usa_a_peca")
        with self.driver.session() as s:
            return s.run(cypher, id=peca_id).data()


class RepositorioLake:
    servico = "rustfs"

    @_protegido("rustfs")
    def ping(self) -> bool:
        from comum.lake import sistema_arquivos

        sistema_arquivos().get_file_info(config.BUCKET_GOLD)
        return True

    @_protegido("rustfs")
    def dias(self, tabela: str) -> list[str]:
        from comum.lake import dias_disponiveis

        return dias_disponiveis(config.BUCKET_GOLD, tabela)

    @_protegido("rustfs")
    def gold(self, tabela: str, dia: str, limite: int) -> list[dict]:
        from comum.lake import ler_tabela

        df = ler_tabela(config.BUCKET_GOLD, tabela, dia).head(limite)
        return df.astype(object).where(df.notna(), None).to_dict(orient="records")
