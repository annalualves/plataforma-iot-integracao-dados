"""Testes da API com repositórios falsos: sem nenhum banco rodando."""
from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from api import dependencias  # noqa: E402
from api.main import app  # noqa: E402
from api.repositorios import ServicoIndisponivel  # noqa: E402


class RedisFalso:
    servico = "redis"

    def ping(self):
        return True

    def ultimo_valor(self, sensor_id):
        if sensor_id == "S-L1-M01-TEMP":
            return {"valor": "57.2", "unidade": "C", "status": "ok", "ts": "2026-12-16T10:00:00.000Z",
                    "maquina_id": "L1-M01"}
        return {}

    def sensores_parados(self, segundos):
        visto = (datetime.now(timezone.utc) - timedelta(seconds=segundos + 5)).timestamp()
        return [("S-L2-M03-UMID", visto)]

    def alertas_recentes(self, minutos):
        return [{"sensor_id": "S-L1-M02-PRES", "anomalia": "travado", "valor": "6.111", "linha_id": "L1"},
                {"sensor_id": "S-L2-M03-UMID", "anomalia": "ausente", "valor": "", "linha_id": "L2"}]


class CassandraFalso:
    servico = "cassandra"

    def __init__(self):
        self.chamadas = []

    def ping(self):
        return True

    def leituras(self, sensor_id, dia, limite):
        self.chamadas.append((sensor_id, dia, limite))
        return [{"ts": "2026-12-16T10:00:00Z", "valor": 57.2, "unidade": "C", "status": "ok"}][:limite]

    def alertas(self, linha_id, dia, limite):
        self.chamadas.append((linha_id, dia, limite))
        return [{"ts_inicio": "2026-12-16T10:00:00Z", "sensor_id": "S-L1-M01-TEMP", "anomalia": "pico"}]


class MongoFalso:
    servico = "mongodb"

    def ping(self):
        return True

    def maquina(self, maquina_id):
        return None if maquina_id == "L2-M05" else {"id": maquina_id, "tipo": "torno_cnc", "sensores": [], "pecas": []}


class Neo4jFalso:
    servico = "neo4j"

    def ping(self):
        return True

    def impacto_maquina(self, maquina_id, niveis):
        return [{"maquina": "L1-M03", "tipo": "fresadora_cnc", "distancia": 1}][:niveis]

    def impacto_peca(self, peca_id, niveis):
        return [{"usa_a_peca": "L1-M02", "impactadas_em_seguida": ["L1-M03"]}]


class LakeFalso:
    servico = "rustfs"

    def ping(self):
        return True

    def dias(self, tabela):
        return [] if tabela == "avaliacao_alertas" else ["2026-12-16", "2026-12-15"]

    def gold(self, tabela, dia, limite):
        return [{"linha_id": "L1", "dt": dia, "leituras": 100}][:limite]


class Fora:
    """Repositório de um banco desligado: toda chamada falha como falharia a conexão."""

    def __init__(self, servico):
        self.servico = servico

    def __getattr__(self, nome):
        def falhar(*_a, **_k):
            raise ServicoIndisponivel(self.servico, "connection refused")
        return falhar


@pytest.fixture
def cassandra():
    return CassandraFalso()


@pytest.fixture
def cliente(cassandra):
    app.dependency_overrides = {
        dependencias.redis_repo: RedisFalso, dependencias.cassandra_repo: lambda: cassandra,
        dependencias.mongo_repo: MongoFalso, dependencias.neo4j_repo: Neo4jFalso,
        dependencias.lake_repo: LakeFalso,
    }
    yield TestClient(app)
    app.dependency_overrides = {}


def test_saude_com_todos_os_bancos(cliente):
    r = cliente.get("/saude")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "servicos": {s: "ok" for s in
                                                      ("redis", "cassandra", "mongodb", "neo4j", "rustfs")}}


def test_saude_parcial_com_banco_fora(cliente):
    app.dependency_overrides[dependencias.neo4j_repo] = lambda: Fora("neo4j")
    corpo = cliente.get("/saude").json()
    assert corpo["status"] == "parcial" and corpo["servicos"]["neo4j"] == "indisponivel"


def test_ultimo_valor_do_sensor(cliente):
    r = cliente.get("/sensores/S-L1-M01-TEMP/ultimo")
    assert r.status_code == 200
    assert r.json()["valor"] == 57.2 and r.json()["tipo"] == "temperatura"


def test_sensor_inexistente_e_sem_leitura_dao_404(cliente):
    assert cliente.get("/sensores/S-NAO-EXISTE/ultimo").status_code == 404
    r = cliente.get("/sensores/S-L1-M02-TEMP/ultimo")   # existe no catálogo, mas sem dado no Redis
    assert r.status_code == 404 and "sem leitura recente" in r.json()["detail"]


def test_leituras_usam_hoje_por_padrao_e_validam_limite(cliente, cassandra):
    assert cliente.get("/sensores/S-L1-M01-TEMP/leituras?limite=5").status_code == 200
    assert cassandra.chamadas[-1] == ("S-L1-M01-TEMP", datetime.now(timezone.utc).date(), 5)
    assert cliente.get("/sensores/S-L1-M01-TEMP/leituras?dia=2026-12-01").json()["dia"] == "2026-12-01"
    assert cliente.get("/sensores/S-L1-M01-TEMP/leituras?limite=0").status_code == 422
    assert cliente.get("/sensores/S-L1-M01-TEMP/leituras?dia=ontem").status_code == 422


def test_sensores_parados(cliente):
    corpo = cliente.get("/sensores/parados?segundos=90").json()
    assert corpo[0]["sensor_id"] == "S-L2-M03-UMID" and corpo[0]["segundos_sem_enviar"] >= 90
    assert cliente.get("/sensores/parados?segundos=10").status_code == 422   # abaixo do lote da Bronze


def test_alertas_recentes_convertem_valor(cliente):
    alertas = cliente.get("/alertas/recentes?minutos=5").json()
    assert [a["valor"] for a in alertas] == [6.111, None]


def test_historico_de_alertas_valida_linha(cliente, cassandra):
    r = cliente.get("/alertas?linha=L1&dia=2026-12-16")
    assert r.status_code == 200 and r.json()["alertas"][0]["anomalia"] == "pico"
    assert cassandra.chamadas[-1] == ("L1", date(2026, 12, 16), 200)
    assert cliente.get("/alertas?linha=L9").status_code == 404
    assert cliente.get("/alertas").status_code == 422   # linha é obrigatória


def test_maquina_e_impacto(cliente):
    assert cliente.get("/maquinas/L1-M02").json()["tipo"] == "torno_cnc"
    assert cliente.get("/maquinas/X-1").status_code == 404                       # fora do catálogo
    assert "carga-catalogo" in cliente.get("/maquinas/L2-M05").json()["detail"]   # catálogo sem carga
    impacto = cliente.get("/maquinas/L1-M02/impacto?niveis=2").json()
    assert impacto["impactadas"][0]["maquina"] == "L1-M03"
    assert cliente.get("/maquinas/L1-M02/impacto?niveis=9").status_code == 422
    assert cliente.get("/pecas/P-003/impacto").status_code == 200
    assert cliente.get("/pecas/P-999/impacto").status_code == 404


def test_gold_usa_o_dia_mais_recente_e_valida_tabela(cliente):
    corpo = cliente.get("/gold/resumo_linha_hora").json()
    assert corpo["dia"] == "2026-12-16" and corpo["linhas"] == 1
    assert cliente.get("/gold/resumo_linha_hora?dia=2026-01-01").status_code == 404
    assert cliente.get("/gold/avaliacao_alertas").status_code == 404          # ainda sem dados
    assert cliente.get("/gold/tabela_secreta").status_code == 422


def test_banco_fora_do_ar_vira_503(cliente):
    app.dependency_overrides[dependencias.cassandra_repo] = lambda: Fora("cassandra")
    r = cliente.get("/sensores/S-L1-M01-TEMP/leituras")
    assert r.status_code == 503
    assert r.json()["servico"] == "cassandra"


def test_repositorio_converte_erro_de_conexao_em_indisponivel():
    from api.repositorios import RepositorioRedis

    class ClienteQuebrado:
        def hgetall(self, _chave):
            raise ConnectionError("Connection refused")

    with pytest.raises(ServicoIndisponivel) as erro:
        RepositorioRedis(cliente=ClienteQuebrado()).ultimo_valor("S-1")
    assert erro.value.servico == "redis"


def test_repositorio_neo4j_sem_dns_vira_indisponivel():
    """O driver do Neo4j lança ValueError quando o nome do banco não resolve (perfil desligado)."""
    from api.repositorios import RepositorioNeo4j

    class DriverSemDns:
        def verify_connectivity(self):
            raise ValueError("Cannot resolve address neo4j:7687")

    with pytest.raises(ServicoIndisponivel):
        RepositorioNeo4j(driver=DriverSemDns()).ping()


def test_documentacao_openapi_lista_as_rotas(cliente):
    rotas = cliente.get("/openapi.json").json()["paths"]
    for rota in ("/saude", "/sensores/{sensor_id}/ultimo", "/alertas/recentes", "/maquinas/{maquina_id}/impacto",
                 "/gold/{tabela}"):
        assert rota in rotas
