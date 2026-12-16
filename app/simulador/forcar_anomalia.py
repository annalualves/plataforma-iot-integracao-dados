"""Força anomalias no simulador em execução, para demonstrar os alertas.

Grava o pedido no Redis (hash simulador:forcar); o simulador o lê na rodada seguinte e
começa a anomalia como se fosse sorteada, com `anomalia_injetada` preenchido. Com
--esperar, acompanha a API até cada alerta aparecer e mostra quanto tempo levou.

Uso (perfis ingestao e streaming no ar):
    docker compose run --rm ferramentas python -m simulador.forcar_anomalia --tipo pico --sensor S-L1-M01-TEMP
    docker compose run --rm ferramentas python -m simulador.forcar_anomalia --tipo todos --esperar

Sem --maquina, escolhe uma máquina sem alertas nos últimos minutos: um sensor que já está
com uma anomalia do mesmo tipo não gera alerta novo (o alerta em aberto não se repete).
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone

from comum import config
from comum.catalogo import carregar_catalogo
from simulador.gerador import TIPOS_ANOMALIA
from simulador.simulador import CHAVE_FORCAR

API_URL = os.environ.get("API_URL", "http://api:8000")
# ordem de exibição; "todos" aplica um tipo a cada sensor da máquina, nesta ordem
ORDEM = ("pico", "travado", "deriva", "ausente")


def pedidos(catalogo: dict, tipo: str, sensor: str | None, maquina: str) -> dict[str, str]:
    """Monta {sensor_id: tipo} a partir dos argumentos."""
    ids = [s["id"] for s in catalogo["sensores"]]
    if tipo != "todos":
        sensor = sensor or next(s["id"] for s in catalogo["sensores"] if s["maquina_id"] == maquina)
        if sensor not in ids:
            raise SystemExit(f"sensor desconhecido: {sensor}")
        return {sensor: tipo}
    da_maquina = [s["id"] for s in catalogo["sensores"] if s["maquina_id"] == maquina]
    if len(da_maquina) < len(ORDEM):
        raise SystemExit(f"máquina desconhecida ou com menos de {len(ORDEM)} sensores: {maquina}")
    return dict(zip(da_maquina, ORDEM))


def maquina_livre(catalogo: dict, api_url: str = API_URL, minutos: int = 2) -> str:
    """Uma máquina sem alertas recentes (pela API); a primeira do catálogo se a API não responder."""
    import httpx

    maquinas = sorted({s["maquina_id"] for s in catalogo["sensores"]})
    try:
        recentes = httpx.get(f"{api_url}/alertas/recentes", params={"minutos": minutos}, timeout=3).json()
    except (httpx.HTTPError, ValueError):
        return maquinas[0]
    ocupadas = {a["maquina_id"] for a in recentes}
    livres = [m for m in maquinas if m not in ocupadas]
    return livres[0] if livres else min(maquinas, key=lambda m: sum(a["maquina_id"] == m for a in recentes))


def enviar(pedido: dict[str, str]) -> None:
    import redis

    redis.Redis(host=config.REDIS_HOST, decode_responses=True).hset(CHAVE_FORCAR, mapping=pedido)


def esperar_alertas(pedido: dict[str, str], desde: datetime, limite_s: float = 60, api_url: str = API_URL,
                    intervalo_s: float = 1.0) -> dict[tuple[str, str], float | None]:
    """Consulta /alertas/recentes até achar um alerta novo para cada (sensor, tipo).

    Devolve os segundos entre o pedido e a detecção (None se não apareceu no prazo).
    """
    import httpx

    faltam = {(s, t) for s, t in pedido.items()}
    achados: dict[tuple[str, str], float | None] = {}
    inicio = time.monotonic()
    while faltam and time.monotonic() - inicio < limite_s:
        try:
            alertas = httpx.get(f"{api_url}/alertas/recentes", params={"minutos": 5}, timeout=3).json()
        except httpx.HTTPError:
            alertas = []
        for a in alertas:
            chave = (a["sensor_id"], a["anomalia"])
            detectado = datetime.fromisoformat(a["detectado_em"].replace("Z", "+00:00"))
            if chave in faltam and detectado >= desde:
                achados[chave] = round((detectado - desde).total_seconds(), 1)
                faltam.discard(chave)
        if faltam:
            time.sleep(intervalo_s)
    return {**achados, **{c: None for c in faltam}}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Força anomalias no simulador (demonstração)")
    p.add_argument("--tipo", required=True, choices=[*TIPOS_ANOMALIA, "todos"])
    p.add_argument("--sensor", help="sensor alvo (padrão: o primeiro da máquina)")
    p.add_argument("--maquina", help="máquina alvo (padrão: uma sem alertas recentes)")
    p.add_argument("--esperar", action="store_true", help="acompanha a API até os alertas aparecerem")
    p.add_argument("--limite", type=float, default=60, help="segundos de espera com --esperar")
    args = p.parse_args(argv)

    catalogo = carregar_catalogo()
    maquina = args.maquina or (None if args.sensor else maquina_livre(catalogo))
    pedido = pedidos(catalogo, args.tipo, args.sensor, maquina)
    desde = datetime.now(timezone.utc)
    enviar(pedido)
    for sensor, tipo in pedido.items():
        print(f"pedido enviado: {tipo:8} em {sensor}")
    if not args.esperar:
        return 0

    print(f"aguardando os alertas na API ({API_URL}) por até {args.limite:.0f} s...")
    resultado = esperar_alertas(pedido, desde, args.limite)
    for (sensor, tipo), segundos in sorted(resultado.items(), key=lambda x: ORDEM.index(x[0][1])):
        situacao = f"detectado em {segundos:.1f} s" if segundos is not None else "NÃO detectado no prazo"
        print(f"  {tipo:8} {sensor:16} {situacao}")
    return 0 if all(v is not None for v in resultado.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
