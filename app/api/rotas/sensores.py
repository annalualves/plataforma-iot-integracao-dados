from __future__ import annotations

from datetime import date, datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query

from api.dependencias import cassandra_repo, catalogo, redis_repo

rotas = APIRouter(prefix="/sensores", tags=["sensores"])


def _sensor(sensor_id: str, cat: dict) -> dict:
    sensor = cat["sensores"].get(sensor_id)
    if sensor is None:
        raise HTTPException(404, f"sensor {sensor_id} não existe no catálogo")
    return sensor


@rotas.get("/parados", summary="Sensores sem enviar há mais de N segundos (Redis)",
           description="O consumidor da Bronze atualiza o Redis a cada lote (até 60 s), então valores "
                       "abaixo de ~90 s listam sensores normais. Para ausências curtas, use /alertas/recentes "
                       "(anomalia 'ausente', detectada pelo streaming).")
def parados(segundos: int = Query(120, ge=60, le=86400), repo=Depends(redis_repo)):
    agora = datetime.now(timezone.utc).timestamp()
    return [{"sensor_id": sid, "ultima_leitura": datetime.fromtimestamp(visto, timezone.utc),
             "segundos_sem_enviar": round(agora - visto)}
            for sid, visto in repo.sensores_parados(segundos)]


@rotas.get("/{sensor_id}/ultimo", summary="Último valor conhecido do sensor (Redis)")
def ultimo(sensor_id: str, repo=Depends(redis_repo), cat=Depends(catalogo)):
    sensor = _sensor(sensor_id, cat)
    dado = repo.ultimo_valor(sensor_id)
    if not dado:
        raise HTTPException(404, f"sem leitura recente do sensor {sensor_id} (o perfil ingestao está rodando?)")
    return {"sensor_id": sensor_id, "tipo": sensor["tipo"], **dado, "valor": float(dado["valor"])}


@rotas.get("/{sensor_id}/leituras", summary="Leituras do sensor num dia, das mais recentes (Cassandra)")
def leituras(sensor_id: str, dia: date | None = None, limite: int = Query(100, ge=1, le=5000),
             repo=Depends(cassandra_repo), cat=Depends(catalogo)):
    _sensor(sensor_id, cat)
    dia = dia or datetime.now(timezone.utc).date()
    return {"sensor_id": sensor_id, "dia": dia, "leituras": repo.leituras(sensor_id, dia, limite)}
