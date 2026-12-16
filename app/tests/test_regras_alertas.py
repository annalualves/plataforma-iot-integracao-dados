from datetime import datetime, timedelta, timezone

from comum.catalogo import carregar_catalogo
from simulador.gerador import GeradorLeituras
from streaming.regras import EstadoSensor, Parametros, ler_ts, processar_leitura, processar_leituras, verificar_ausencia

SENSOR = {"id": "S-1", "maquina_id": "M-1", "linha_id": "L1", "tipo": "temperatura", "media": 55.0,
          "desvio": 4.0, "limites": {"warning": 75.0, "error": 85.0}}
T0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)


def _leitura(i, valor):
    ts = (T0 + timedelta(seconds=i)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {"sensor_id": "S-1", "maquina_id": "M-1", "linha_id": "L1", "tipo": "temperatura",
            "valor": valor, "ts": ts}


def _serie(valores, inicio=0):
    return [_leitura(inicio + i, v) for i, v in enumerate(valores)]


NORMAL = [55.0, 54.2, 55.9, 55.1, 54.6, 56.0, 55.3, 54.8, 55.5, 54.9]


def _tipos(alertas):
    return [a["anomalia"] for a in alertas]


def test_sinal_normal_nao_gera_alerta():
    assert processar_leituras(EstadoSensor(), _serie(NORMAL * 5), SENSOR) == []


def test_pico_gera_um_alerta_e_nao_entra_no_historico():
    est = EstadoSensor()
    alertas = processar_leituras(est, _serie(NORMAL + [99.0] + NORMAL[:3]), SENSOR)
    assert _tipos(alertas) == ["pico"]
    assert 99.0 not in est.valores
    assert alertas[0]["valor"] == 99.0


def test_valor_alto_sem_salto_nao_e_pico():
    # subiu aos poucos até passar do limite: não é pico (é deriva, se for regular)
    valores = [55 + 3.5 * i for i in range(10)]  # 55 -> 86.5, passos iguais
    assert "pico" not in _tipos(processar_leituras(EstadoSensor(), _serie(valores), SENSOR))


def test_travado_alerta_uma_vez_e_reabre_depois_de_normalizar():
    p = Parametros(travado_repeticoes=8)
    serie = NORMAL + [56.1] * 12 + NORMAL + [57.3] * 9
    alertas = processar_leituras(EstadoSensor(), _serie(serie), SENSOR, p)
    assert _tipos(alertas) == ["travado", "travado"]


def test_travado_curto_nao_alerta():
    assert processar_leituras(EstadoSensor(), _serie(NORMAL + [56.1] * 6 + NORMAL), SENSOR) == []


def test_deriva_regular_e_detectada_uma_vez():
    subida = [55 + 0.8 * i for i in range(30)]
    alertas = processar_leituras(EstadoSensor(), _serie(NORMAL + subida), SENSOR)
    assert _tipos(alertas) == ["deriva"]


def test_subida_irregular_nao_e_deriva():
    # sobe sempre, mas aos trancos (como a volta natural à média)
    irregular = [48.0, 48.2, 50.5, 50.6, 53.9, 54.0, 54.1, 57.2, 57.3, 59.8, 59.9]
    assert processar_leituras(EstadoSensor(), _serie(irregular), SENSOR) == []


def test_ausente_detectado_na_volta_do_sensor():
    serie = _serie(NORMAL) + _serie(NORMAL, inicio=len(NORMAL) + 20)  # lacuna de 20 s
    alertas = processar_leituras(EstadoSensor(), serie, SENSOR)
    assert _tipos(alertas) == ["ausente"]
    assert alertas[0]["ts_inicio"] == serie[len(NORMAL) - 1]["ts"]   # começa na última leitura vista
    assert alertas[0]["valor"] is None


def test_ausente_pelo_timeout_nao_repete_e_fecha_com_leitura_nova():
    est = EstadoSensor()
    processar_leituras(est, _serie(NORMAL), SENSOR)
    ultimo = ler_ts(est.ultimo_ts)
    assert verificar_ausencia(est, SENSOR, ultimo + timedelta(seconds=5)) == []
    assert _tipos(verificar_ausencia(est, SENSOR, ultimo + timedelta(seconds=9))) == ["ausente"]
    assert verificar_ausencia(est, SENSOR, ultimo + timedelta(seconds=20)) == []   # já aberto
    # a volta do sensor fecha o alerta sem emitir outro
    assert processar_leitura(est, _leitura(40, 55.0), SENSOR) == []
    assert "ausente" not in est.abertos


def test_estado_sobrevive_a_serializacao():
    est = EstadoSensor()
    processar_leituras(est, _serie(NORMAL + [56.1] * 9), SENSOR)
    copia = EstadoSensor.de_json(est.para_json())
    assert copia == est
    assert EstadoSensor.de_json(None) == EstadoSensor()


def test_regras_acertam_o_gabarito_do_simulador():
    """10 minutos de simulação com anomalias: cada alerta deve cair num episódio do mesmo tipo,
    e quase todos os episódios devem ser detectados."""
    sensores = carregar_catalogo()["sensores"]
    gerador = GeradorLeituras(sensores, seed=7, prob_anomalia=0.01)
    estados = {s["id"]: EstadoSensor() for s in sensores}
    episodios, corrente, alertas = [], {}, []
    for i in range(600):
        agora = T0 + timedelta(seconds=i)
        for s in sensores:
            leitura = gerador.leitura(s, agora)
            anomalia = leitura["anomalia_injetada"] if leitura else "ausente"
            atual = corrente.get(s["id"])
            if atual and (anomalia != atual[1] or atual[1] == "pico"):
                episodios.append(corrente.pop(s["id"]))
            if anomalia and s["id"] not in corrente:
                corrente[s["id"]] = [s["id"], anomalia, agora, agora]
            elif anomalia:
                corrente[s["id"]][3] = agora
            if leitura:
                alertas += processar_leitura(estados[s["id"]], leitura, s)
    episodios += corrente.values()

    folga = timedelta(seconds=2)
    detectados, corretos = set(), 0
    for a in alertas:
        inicio = ler_ts(a["ts_inicio"])
        for k, (sid, tipo, ini, fim) in enumerate(episodios):
            if sid == a["sensor_id"] and tipo == a["anomalia"] and ini - folga <= inicio <= fim + folga:
                detectados.add(k)
                corretos += 1
                break
    # episódios ainda em curso no fim da simulação podem não ter sido detectados
    assert len(detectados) / len(episodios) >= 0.9
    assert corretos / len(alertas) >= 0.95
