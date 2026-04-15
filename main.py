import os
import time
import json
from dotenv import load_dotenv
import paho.mqtt.client as mqtt

# Cargar variables del archivo .env
load_dotenv()

# Configuración desde .env
HA_URL = os.getenv("HA_URL")
HA_TOKEN = os.getenv("HA_TOKEN")

MQTT_BROKER = os.getenv("MQTT_BROKER", "127.0.0.1")   # Cambia si tu broker no está en localhost
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "frigate/#")     # Ejemplo: todos los topics de Frigate

if not HA_TOKEN:
    print("ERROR: No se encontró HA_TOKEN en el archivo .env")
    exit(1)

print(f"Configuración cargada:")
print(f"HA_URL     → {HA_URL}")
print(f"MQTT Broker → {MQTT_BROKER}:{MQTT_PORT}")
print(f"Escuchando topic → {MQTT_TOPIC}")

# ====================== CALLBACKS MQTT ======================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✅ Conectado al broker MQTT correctamente")
        client.subscribe(MQTT_TOPIC)
        print(f"   Suscrito al topic: {MQTT_TOPIC}")
    else:
        print(f"❌ Error de conexión. Código: {rc}")

def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode("utf-8")
        print(f"\n📨 Mensaje recibido en {msg.topic}")
        
        # Intentar parsear como JSON (Frigate suele enviar JSON)
        try:
            data = json.loads(payload)
            print(f"   → JSON recibido: {json.dumps(data, indent=2)[:300]}...")  # mostrar solo parte
        except:
            print(f"   → Payload (texto): {payload[:200]}...")

        # Aquí puedes agregar lógica para enviar a Home Assistant via REST API
        # Ejemplo futuro:
        # send_to_home_assistant(msg.topic, data)

    except Exception as e:
        print(f"Error procesando mensaje: {e}")

# ====================== CLIENTE MQTT ======================
client = mqtt.Client(client_id="mqtt_frigate_logger")
client.on_connect = on_connect
client.on_message = on_message

# Conectar al broker
print("Intentando conectar al broker MQTT...")
client.connect(MQTT_BROKER, MQTT_PORT, 60)

# Mantener el script corriendo
try:
    client.loop_forever()
except KeyboardInterrupt:
    print("\n🛑 Detenido por el usuario")
    client.disconnect()
except Exception as e:
    print(f"Error: {e}")
