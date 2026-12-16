"""Regras de detecção de anomalias, por sensor, sem dependência de Spark ou Kafka.

O job de streaming (spark/streaming_alertas.py) guarda um EstadoSensor por sensor
e chama `processar_leituras` a cada micro-lote, e `verificar_ausencia` quando o
sensor fica sem enviar. As mesmas funções são usadas nos testes.

Regras (calibradas pelo simulador: ruído normal de ~0,5 desvio-padrão):

- pico:    valor >= limite de error E pelo menos `pico_desvios` desvios acima da média
           das últimas leituras. Um alerta por pico; a leitura do pico não entra no
           histórico (como no simulador, ela não muda o "estado" do sensor).
- travado: `travado_repeticoes` leituras seguidas exatamente iguais. Fecha quando o
           valor muda.
- deriva:  as últimas `deriva_janela` leituras sobem sem parar, em passos regulares
           (coeficiente de variação dos incrementos <= `deriva_cv_max`), e a alta total
           passa de `deriva_desvios_min` desvios. A regularidade separa a deriva (desgaste,
           aquecimento) da volta natural à média, que também sobe mas aos trancos.
           Fecha quando o valor deixa de subir.
- ausente: o sensor ficou mais de `ausente_segundos` sem enviar. Detectado pelo
           timeout do estado (sensor ainda parado) ou pela lacuna quando ele volta.
           Fecha quando chega uma leitura nova.

Um alerta aberto não é emitido de novo até fechar: uma anomalia vira um alerta.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone


@dataclass(frozen=True)
class Parametros:
    pico_desvios: float = 4.0
    pico_media_de: int = 5
    travado_repeticoes: int = 8
    deriva_janela: int = 10
    deriva_desvios_min: float = 1.0
    deriva_cv_max: float = 0.5
    ausente_segundos: float = 8.0
    historico: int = 20


@dataclass
class EstadoSensor:
    valores: list[float] = field(default_factory=list)   # últimos valores (sem picos)
    repeticoes: int = 0                                    # leituras seguidas iguais à anterior
    ultimo_ts: str | None = None                           # ISO 8601, UTC
    abertos: list[str] = field(default_factory=list)       # anomalias com alerta em aberto

    def para_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def de_json(cls, texto: str | None) -> "EstadoSensor":
        return cls(**json.loads(texto)) if texto else cls()


def ler_ts(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def _iso(instante: datetime) -> str:
    return instante.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


_DA_LEITURA = object()


def _alerta(leitura: dict, anomalia: str, ts_inicio: str, detalhe: str, valor=_DA_LEITURA) -> dict:
    return {
        "sensor_id": leitura["sensor_id"], "maquina_id": leitura["maquina_id"],
        "linha_id": leitura["linha_id"], "tipo": leitura["tipo"], "anomalia": anomalia,
        "ts_inicio": ts_inicio, "valor": leitura.get("valor") if valor is _DA_LEITURA else valor,
        "detalhe": detalhe,
    }


def _abrir(estado: EstadoSensor, anomalia: str) -> bool:
    """Marca a anomalia como aberta. Devolve False se ela já estava aberta (não alertar de novo)."""
    if anomalia in estado.abertos:
        return False
    estado.abertos.append(anomalia)
    return True


def _fechar(estado: EstadoSensor, anomalia: str) -> None:
    if anomalia in estado.abertos:
        estado.abertos.remove(anomalia)


def processar_leitura(estado: EstadoSensor, leitura: dict, sensor: dict,
                      p: Parametros = Parametros()) -> list[dict]:
    """Atualiza o estado com uma leitura (em ordem de ts) e devolve os alertas novos."""
    alertas: list[dict] = []
    valor = float(leitura["valor"])
    ts = leitura["ts"]
    desvio = float(sensor["desvio"])

    # ausente: a leitura chegou depois de uma lacuna (o timeout pode não ter disparado a tempo)
    if estado.ultimo_ts is not None:
        lacuna = (ler_ts(ts) - ler_ts(estado.ultimo_ts)).total_seconds()
        if lacuna > p.ausente_segundos and _abrir(estado, "ausente"):
            alertas.append(_alerta(leitura, "ausente", estado.ultimo_ts,
                                   f"sem leituras por {lacuna:.0f} s", valor=None))
    _fechar(estado, "ausente")
    if estado.ultimo_ts is None or ler_ts(ts) > ler_ts(estado.ultimo_ts):
        estado.ultimo_ts = ts

    # pico: leitura isolada muito acima do normal; não entra no histórico
    recentes = estado.valores[-p.pico_media_de:]
    if recentes:
        media = sum(recentes) / len(recentes)
        if valor >= sensor["limites"]["error"] and valor - media >= p.pico_desvios * desvio:
            alertas.append(_alerta(leitura, "pico", ts,
                                   f"{valor:.3f} vs média recente {media:.3f} ({(valor - media) / desvio:.1f} desvios)"))
            return alertas

    # travado: mesmo valor repetido
    if estado.valores and valor == estado.valores[-1]:
        estado.repeticoes += 1
    else:
        estado.repeticoes = 0
        _fechar(estado, "travado")
    if estado.repeticoes + 1 >= p.travado_repeticoes and _abrir(estado, "travado"):
        alertas.append(_alerta(leitura, "travado", ts, f"{estado.repeticoes + 1} leituras iguais a {valor:.3f}"))

    # deriva: subida contínua e relevante
    if estado.valores and valor <= estado.valores[-1]:
        _fechar(estado, "deriva")
    estado.valores = (estado.valores + [valor])[-p.historico:]
    janela = estado.valores[-p.deriva_janela:]
    incrementos = [b - a for a, b in zip(janela, janela[1:])]
    if len(janela) == p.deriva_janela and all(d > 0 for d in incrementos):
        alta = janela[-1] - janela[0]
        media_inc = alta / len(incrementos)
        cv = (sum((d - media_inc) ** 2 for d in incrementos) / len(incrementos)) ** 0.5 / media_inc
        if alta >= p.deriva_desvios_min * desvio and cv <= p.deriva_cv_max and _abrir(estado, "deriva"):
            alertas.append(_alerta(leitura, "deriva", ts,
                                   f"subiu {alta:.3f} ({alta / desvio:.1f} desvios) em {p.deriva_janela} leituras"))
    return alertas


def processar_leituras(estado: EstadoSensor, leituras: list[dict], sensor: dict,
                       p: Parametros = Parametros()) -> list[dict]:
    """Processa várias leituras de um sensor, em ordem de ts."""
    alertas = []
    for leitura in sorted(leituras, key=lambda l: l["ts"]):
        alertas.extend(processar_leitura(estado, leitura, sensor, p))
    return alertas


def verificar_ausencia(estado: EstadoSensor, sensor: dict, agora: datetime,
                       p: Parametros = Parametros()) -> list[dict]:
    """Chamada quando o sensor não mandou nada: alerta se passou do limite sem leituras."""
    if estado.ultimo_ts is None:
        return []
    parado = (agora - ler_ts(estado.ultimo_ts)).total_seconds()
    if parado > p.ausente_segundos and _abrir(estado, "ausente"):
        base = {"sensor_id": sensor["id"], "maquina_id": sensor["maquina_id"],
                "linha_id": sensor["linha_id"], "tipo": sensor["tipo"], "valor": None}
        return [_alerta(base, "ausente", estado.ultimo_ts, f"sem leituras há {parado:.0f} s")]
    return []


def agora_iso() -> str:
    return _iso(datetime.now(timezone.utc))
