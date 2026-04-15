# frigate_medianera_logger.py
import paho.mqtt.client as mqtt
import json
import datetime
import time
import os
import urllib.request
import urllib.error

# ================== CONFIGURACIÓN ==================
BROKER   = "172.16.0.254"
PORT     = 1883
USERNAME = "mqttuser"
PASSWORD = "LunluntaHA"

CAMERA   = "PERIMETRO_MEDIANERA_OESTE_SUR"

FRIGATE_URL = "http://172.16.0.248:5000"

LOG_TXT  = "medianera_historico.log"
LOG_JSON = "medianera_historico.jsonl"

SNAPSHOT_DIR = "snapshots_p3"
MIN_DURACION_INGRESO_REAL = 3.0
LADO_BORDE_UMBRAL = 0.10
P3_COOLDOWN_SEC = 15
BUFFER_TTL_SEC = 600
# ===================================================

TOPIC_EVENTS   = "frigateRIG/events"
TOPIC_SNAPSHOT = f"frigateRIG/{CAMERA}/person/snapshot"

_last_p3_ts = 0.0
_buffer_zonas_por_id = {}


def init_logs():
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(LOG_TXT, "w", encoding="utf-8") as f:
        f.write(f"{'─'*90}\n")
        f.write(f"SESIÓN INICIADA · {ts}\n")
        f.write(f"Broker: {BROKER} · Cámara: {CAMERA}\n")
        f.write(f"{'─'*90}\n")
    with open(LOG_JSON, "w", encoding="utf-8") as f:
        pass
    os.makedirs(SNAPSHOT_DIR, exist_ok=True)

def log_txt(linea: str):
    timestamp = datetime.datetime.now().strftime("%H:%M:%S")
    entrada   = f"{timestamp} | {linea}"
    print(entrada)
    try:
        with open(LOG_TXT, "a", encoding="utf-8") as f:
            f.write(entrada + "\n")
    except:
        pass

def log_json(registro: dict):
    try:
        with open(LOG_JSON, "a", encoding="utf-8") as f:
            f.write(json.dumps(registro, ensure_ascii=False) + "\n")
    except Exception as e:
        log_txt(f"ERROR escribiendo JSON: {e}")

def timestamp_to_human(ts):
    if not ts:
        return "—"
    return datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _zona_short(zona: str) -> str:
    if zona.startswith("pro_") or zona.startswith("acc_"):
        return "PRO"
    if zona.startswith("zon_"):
        return "ZON"
    return zona[:3].upper()


def _limpiar_buffers_viejos():
    ahora = time.time()
    ids_a_borrar = [
        oid for oid, data in _buffer_zonas_por_id.items()
        if ahora - data["last_update"] > BUFFER_TTL_SEC
    ]
    for oid in ids_a_borrar:
        del _buffer_zonas_por_id[oid]
    if ids_a_borrar:
        log_txt(f"🧹 Limpieza: descartados {len(ids_a_borrar)} buffer(s) huérfano(s)")


def acumular_zona(obj_id: str, zona_short: str):
    if obj_id not in _buffer_zonas_por_id:
        _buffer_zonas_por_id[obj_id] = {"zonas": [], "last_update": time.time()}
    buf = _buffer_zonas_por_id[obj_id]
    if not buf["zonas"] or buf["zonas"][-1] != zona_short:
        buf["zonas"].append(zona_short)
    buf["last_update"] = time.time()


def consumir_buffer(obj_id: str):
    data = _buffer_zonas_por_id.pop(obj_id, None)
    if data is None:
        return []
    return data["zonas"]


def get_diagnostico(entered_zones, duration):
    """Lógica original — fallback cuando no hay datos del buffer."""
    if not entered_zones:
        return "⚠ Sin zonas — solapamiento insuficiente"

    seq    = " → ".join(entered_zones)
    bordes = [z for z in entered_zones if z.startswith("pro_") or z.startswith("acc_")]
    zonas  = [z for z in entered_zones if z.startswith("zon_")]

    if not bordes:
        return f"🔵 Movimiento interno ({duration}s) → {seq}"
    if not zonas:
        return f"⚠ Solo borde PRO — no llegó al interior ({duration}s) → {seq}"

    if entered_zones[0].startswith("pro_") or entered_zones[0].startswith("acc_"):
        if duration >= MIN_DURACION_INGRESO_REAL:
            return f"✅ INGRESO ({duration}s) → {seq}"
        else:
            return f"⚠ INGRESO CORTO — posible falso ({duration}s) → {seq}"
    else:
        return f"🚶 EGRESO ({duration}s) → {seq}"


def clasificar_secuencia(secuencia_zonas, duration):
    """Clasifica el evento usando la secuencia cronológica de zonas."""
    if not secuencia_zonas:
        return "⚠ Sin zonas"

    seq_str = " → ".join(secuencia_zonas)
    n = len(secuencia_zonas)

    if n == 1:
        if secuencia_zonas[0] == "PRO":
            return f"⚠ SOLO PRO ({duration}s) → {seq_str}"
        if secuencia_zonas[0] == "ZON":
            return f"🔵 INTERNO ({duration}s) → {seq_str}"
        return f"· OTRO ({duration}s) → {seq_str}"

    if n == 2:
        if secuencia_zonas == ["PRO", "ZON"]:
            if duration >= MIN_DURACION_INGRESO_REAL:
                return f"✅ INGRESO ({duration}s) → {seq_str}"
            return f"⚠ INGRESO CORTO ({duration}s) → {seq_str}"
        if secuencia_zonas == ["ZON", "PRO"]:
            return f"🚶 EGRESO ({duration}s) → {seq_str}"

    if n >= 3:
        if secuencia_zonas[0] == "PRO" and secuencia_zonas[-1] == "PRO":
            return f"🔄 INGRESO Y SALIDA ({duration}s) → {seq_str}"
        if secuencia_zonas[0] == "ZON" and secuencia_zonas[-1] == "ZON":
            return f"🔄 EGRESO Y RETORNO ({duration}s) → {seq_str}"
        if secuencia_zonas[0] == "PRO" and secuencia_zonas[-1] == "ZON":
            return f"✅ INGRESO MULTI ({duration}s) → {seq_str}"
        if secuencia_zonas[0] == "ZON" and secuencia_zonas[-1] == "PRO":
            return f"🚶 EGRESO MULTI ({duration}s) → {seq_str}"

    return f"· COMPLEJO ({duration}s) → {seq_str}"


def _extraer_tipo_label(diag: str) -> str:
    if "INGRESO Y SALIDA" in diag:
        return "🔄 IN+OUT"
    if "EGRESO Y RETORNO" in diag:
        return "🔄 OUT+IN"
    if "INGRESO MULTI" in diag:
        return "✅ IN MULTI"
    if "EGRESO MULTI" in diag:
        return "🚶 OUT MULTI"
    if "INGRESO CORTO" in diag:
        return "⚠ CORTO"
    if "INGRESO" in diag:
        return "✅ INGRESO"
    if "EGRESO" in diag:
        return "🚶 EGRESO"
    if "SOLO PRO" in diag or "Solo borde PRO" in diag:
        return "⚠ SOLO PRO"
    if "INTERNO" in diag or "Movimiento interno" in diag:
        return "🔵 INTERNO"
    if "Sin zonas" in diag:
        return "⚠ SIN ZONA"
    return "· OTRO"


def calcular_lado(box, umbral=LADO_BORDE_UMBRAL):
    """
    Calcula por qué borde del frame está pegado el bbox.
    Sirve tanto para lado de entrada (primer box) como de salida (último box).
    """
    if not box or len(box) != 4:
        return "—"
    try:
        x_centro, y_centro, ancho, alto = box
        x1 = x_centro - ancho / 2
        x2 = x_centro + ancho / 2
        y1 = y_centro - alto / 2
        y2 = y_centro + alto / 2

        pegado_izq = x1 < umbral
        pegado_der = x2 > (1.0 - umbral)
        pegado_sup = y1 < umbral
        pegado_inf = y2 > (1.0 - umbral)

        if pegado_sup and pegado_izq: return "SUP-IZQ"
        if pegado_sup and pegado_der: return "SUP-DER"
        if pegado_inf and pegado_izq: return "INF-IZQ"
        if pegado_inf and pegado_der: return "INF-DER"
        if pegado_izq: return "IZQUIERDA"
        if pegado_der: return "DERECHA"
        if pegado_sup: return "SUPERIOR"
        if pegado_inf: return "INFERIOR"
        return "CENTRO"
    except (TypeError, ValueError):
        return "—"


def fetch_lados_entrada_salida(obj_id: str):
    """
    Consulta el timeline UNA SOLA VEZ y extrae:
    - lado_entrada: del primer entry 'visible' (momento de aparición)
    - lado_salida:  del último entry con box válido (momento de desaparición)
    Si la consulta falla, devuelve ('—', '—').
    """
    url = f"{FRIGATE_URL}/api/timeline?source_id={obj_id}"
    try:
        with urllib.request.urlopen(url, timeout=2.0) as resp:
            timeline = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, json.JSONDecodeError, TimeoutError) as e:
        log_txt(f"⚠ Timeline no disponible para {obj_id[:12]}...: {e}")
        return ("—", "—")

    if not isinstance(timeline, list) or len(timeline) == 0:
        return ("—", "—")

    # Lado de entrada: primer entry 'visible'
    primer_visible = next(
        (entry for entry in timeline if entry.get("class_type") == "visible"),
        timeline[0]
    )
    box_inicial = primer_visible.get("data", {}).get("box")
    lado_entrada = calcular_lado(box_inicial)

    # Lado de salida: último entry que tenga un box válido.
    # Recorremos el timeline al revés buscando un box no-nulo.
    box_final = None
    for entry in reversed(timeline):
        b = entry.get("data", {}).get("box")
        if b and len(b) == 4:
            box_final = b
            break
    lado_salida = calcular_lado(box_final)

    return (lado_entrada, lado_salida)


# ── Handler P3 ─────────────────────────────────────────────

def handle_p3_snapshot(jpeg_bytes: bytes, retained: bool = False):
    global _last_p3_ts

    if retained:
        size_kb = len(jpeg_bytes) / 1024
        log_txt(f"🔁 [P3] Snapshot RETAINED ignorado al arranque ({size_kb:.1f} KB) — mensaje viejo del broker")
        return

    now = time.time()
    if now - _last_p3_ts < P3_COOLDOWN_SEC:
        return
    _last_p3_ts = now

    ts_file = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(SNAPSHOT_DIR, f"{CAMERA}_{ts_file}.jpg")
    try:
        with open(path, "wb") as f:
            f.write(jpeg_bytes)
        size_kb = len(jpeg_bytes) / 1024
        log_txt(f"🚨 [P3] Persona detectada en {CAMERA} | snapshot: {path} ({size_kb:.1f} KB)")
        log_json({
            "fecha":      datetime.datetime.now().strftime("%Y-%m-%d"),
            "hora_local": datetime.datetime.now().strftime("%H:%M:%S"),
            "tipo":       "p3_snapshot",
            "camera":     CAMERA,
            "snapshot":   path,
            "size_kb":    round(size_kb, 1),
        })
    except Exception as e:
        log_txt(f"ERROR guardando snapshot P3: {e}")


# ── Callbacks MQTT ─────────────────────────────────────────

def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        init_logs()
        log_txt("✅ Conectado al broker MQTT")
        client.subscribe([(TOPIC_EVENTS, 0), (TOPIC_SNAPSHOT, 0)])
        log_txt(f"📡 Suscrito a {TOPIC_EVENTS}")
        log_txt(f"📡 Suscrito a {TOPIC_SNAPSHOT} (P3 tiempo real)")
        log_txt(f"🔗 Frigate API: {FRIGATE_URL}")
        log_txt(f"⏱ Min. duración para ingreso real: {MIN_DURACION_INGRESO_REAL}s")
        log_txt(f"⏱ Cooldown P3: {P3_COOLDOWN_SEC}s")
        log_txt(f"🔁 Filtro de mensajes retained: ACTIVO")
        log_txt(f"🧭 Cálculo de lado entrada+salida: ACTIVO (umbral {LADO_BORDE_UMBRAL})")
        log_txt(f"🔄 Detección ida y vuelta: ACTIVA (buffer MQTT en vivo)")
        log_txt(f"🧹 TTL de buffer huérfano: {BUFFER_TTL_SEC}s")
    else:
        log_txt(f"❌ Falló la conexión · Código: {reason_code}")

def on_message(client, userdata, msg):
    if msg.topic == TOPIC_SNAPSHOT:
        handle_p3_snapshot(msg.payload, retained=msg.retain)
        return

    if msg.retain:
        return

    try:
        p          = json.loads(msg.payload.decode("utf-8"))
        event_type = p.get("type")
        after      = p.get("after", {})
        before     = p.get("before", {})

        if after.get("camera") != CAMERA and before.get("camera") != CAMERA:
            return

        fecha         = datetime.datetime.now().strftime("%Y-%m-%d")
        now_local     = datetime.datetime.now().strftime("%H:%M:%S")
        obj_id        = after.get("id") or before.get("id", "—")
        label         = after.get("label", "unknown")
        score         = after.get("score") or after.get("data", {}).get("score") or 0
        start_time    = after.get("start_time")
        end_time      = after.get("end_time")
        current_zones = after.get("current_zones", [])
        entered_zones = after.get("entered_zones", [])

        duration  = round(end_time - start_time, 1) if (
                        event_type == "end" and start_time and end_time) else 0
        hora_start = timestamp_to_human(start_time)
        hora_end   = timestamp_to_human(end_time) if end_time else "—"

        if event_type == "new":
            log_txt(f"[NEW] 👤 {label} | Score: {score:.2f} | Inicio: {hora_start} | ID: {obj_id[:20]}...")
            if current_zones:
                for z in current_zones:
                    acumular_zona(obj_id, _zona_short(z))
            else:
                acumular_zona(obj_id, "__init__")
                _buffer_zonas_por_id[obj_id]["zonas"].clear()

        elif event_type == "update" and current_zones:
            prev = before.get("current_zones", [])
            if current_zones != prev:
                zona  = current_zones[-1] if current_zones else "—"
                icono = ("🔴 PRO" if zona.startswith("pro_") else
                         "🟡 ACC" if zona.startswith("acc_") else
                         "🟢 ZON" if zona.startswith("zon_") else "·    ")
                log_txt(f"[ZONA] {icono} · {zona} | ID: {obj_id[:20]}...")
                acumular_zona(obj_id, _zona_short(zona))

        elif event_type == "end":
            secuencia_zonas = consumir_buffer(obj_id)
            lado_entrada, lado_salida = fetch_lados_entrada_salida(obj_id)

            if secuencia_zonas:
                diag = clasificar_secuencia(secuencia_zonas, duration)
                seq_para_log = " → ".join(secuencia_zonas)
            else:
                diag = get_diagnostico(entered_zones, duration)
                seq_para_log = " → ".join(entered_zones) if entered_zones else "—"

            tipo_label       = _extraer_tipo_label(diag)
            hora_start_corta = hora_start.split(" ")[1] if " " in hora_start else hora_start
            hora_end_corta   = hora_end.split(" ")[1]   if " " in hora_end   else hora_end

            log_txt(
                f"{tipo_label:<12} | {lado_entrada:<9} → {lado_salida:<9} | {seq_para_log} | "
                f"inicio {hora_start_corta} → fin {hora_end_corta} | {duration}s"
            )

            log_json({
                "fecha":             fecha,
                "hora_local":        now_local,
                "hora_start":        hora_start,
                "hora_end":          hora_end,
                "tipo":              "end",
                "id":                obj_id,
                "camera":            CAMERA,
                "label":             label,
                "score":             round(score, 2),
                "duracion_s":        duration,
                "entered_zones":     entered_zones,
                "secuencia_zonas":   secuencia_zonas,
                "lado_entrada":      lado_entrada,
                "lado_salida":       lado_salida,
                "diagnostico":       diag
            })

            _limpiar_buffers_viejos()

    except Exception as e:
        log_txt(f"ERROR procesando mensaje: {e}")


# ── Main ───────────────────────────────────────────────────

if __name__ == "__main__":
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"frigate_logger_{CAMERA}"
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.username_pw_set(USERNAME, PASSWORD)

    print("🚀 Iniciando logger...")

    while True:
        try:
            client.connect(BROKER, PORT, 60)
            client.loop_forever()
        except KeyboardInterrupt:
            log_txt("🛑 Script detenido por el usuario")
            break
        except Exception as e:
            print(f"❌ Error: {e} — Reintentando en 8s...")
            time.sleep(8)