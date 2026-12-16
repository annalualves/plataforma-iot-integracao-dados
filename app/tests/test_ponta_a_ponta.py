"""Teste ponta a ponta: anomalia forçada no simulador -> Kafka -> Spark Streaming -> Redis -> API.

Precisa da plataforma no ar (perfis ingestao e streaming) e roda só com E2E=1:
    docker compose run --rm -e E2E=1 ferramentas pytest -q tests/test_ponta_a_ponta.py
"""
import os
from datetime import datetime, timezone

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("E2E") != "1", reason="defina E2E=1 com a plataforma no ar")

# pico sai no lote seguinte; travado e deriva precisam de 8 e 10 leituras; ausente espera
# 8 s sem leitura + marca d'água de 5 s. Com folga para lotes de 5 s.
LIMITE_S = {"pico": 15, "travado": 25, "deriva": 30, "ausente": 40}


def test_cada_tipo_de_anomalia_forcada_vira_alerta_na_api():
    """Força os quatro tipos numa máquina sem alertas recentes. O simulador segue sorteando
    anomalias (1% por leitura): se o sensor alvo já estava numa anomalia ainda não detectada,
    a forçada se mistura com ela. Por isso, um tipo não detectado tem mais uma tentativa em
    outra máquina."""
    from comum.catalogo import carregar_catalogo
    from simulador.forcar_anomalia import enviar, esperar_alertas, maquina_livre, pedidos

    catalogo = carregar_catalogo()
    atrasos: dict[str, float | None] = {}
    for _tentativa in range(2):
        faltam = [t for t in LIMITE_S if atrasos.get(t) is None]
        if not faltam:
            break
        pedido = {s: t for s, t in pedidos(catalogo, "todos", None, maquina_livre(catalogo)).items() if t in faltam}
        desde = datetime.now(timezone.utc)
        enviar(pedido)
        resultado = esperar_alertas(pedido, desde, limite_s=max(LIMITE_S[t] for t in faltam) + 5)
        atrasos.update({tipo: resultado[(sensor, tipo)] for sensor, tipo in pedido.items()})
    assert all(s is not None for s in atrasos.values()), f"não detectados: {atrasos}"
    assert all(atrasos[t] <= LIMITE_S[t] for t in atrasos), f"acima do limite: {atrasos}"


def test_alerta_chega_ao_topico_e_ao_historico():
    import httpx
    from confluent_kafka import Consumer, TopicPartition

    from comum import config
    from comum.catalogo import carregar_catalogo
    from simulador.forcar_anomalia import API_URL, enviar, esperar_alertas, maquina_livre

    catalogo = carregar_catalogo()
    maquina = maquina_livre(catalogo)
    sensor = next(s["id"] for s in catalogo["sensores"] if s["maquina_id"] == maquina)
    linha = maquina.split("-")[0]
    desde = datetime.now(timezone.utc)
    enviar({sensor: "pico"})
    assert esperar_alertas({sensor: "pico"}, desde, limite_s=20)[(sensor, "pico")] is not None

    # histórico no Cassandra, pela API
    hist = httpx.get(f"{API_URL}/alertas", params={"linha": linha, "limite": 50}, timeout=5).json()["alertas"]
    assert any(a["sensor_id"] == sensor and a["anomalia"] == "pico" for a in hist)

    # tópico alertas.anomalias: lê as últimas mensagens
    consumidor = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "teste-e2e",
                           "enable.auto.commit": False})
    _, fim = consumidor.get_watermark_offsets(TopicPartition(config.TOPICO_ALERTAS, 0), timeout=5)
    consumidor.assign([TopicPartition(config.TOPICO_ALERTAS, 0, max(0, fim - 50))])
    chaves = []
    for _ in range(50):
        msg = consumidor.poll(2)
        if msg is None:
            break
        if not msg.error():
            chaves.append(msg.key().decode())
    consumidor.close()
    assert sensor in chaves
