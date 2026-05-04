"""
MQTT Publisher — Eclipse Mosquitto
Envia mensagens JSON em intervalos configuráveis com QoS selecionável.
"""

import paho.mqtt.client as mqtt
import json
import time
import logging
import os
import random
from datetime import datetime

# ──────────────────────────────────────────
# Configuração de Logs
# ──────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PUBLISHER] %(levelname)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("publisher.log"),
    ],
)
log = logging.getLogger(__name__)

# ──────────────────────────────────────────
# Configurações (via variáveis de ambiente ou padrão)
# ──────────────────────────────────────────
BROKER_HOST    = os.getenv("MQTT_HOST", "localhost")
BROKER_PORT    = int(os.getenv("MQTT_PORT", 1883))
USERNAME       = os.getenv("MQTT_USER", "admin")
PASSWORD       = os.getenv("MQTT_PASS", "admin123")
QOS            = int(os.getenv("MQTT_QOS", 1))          # 0, 1 ou 2
INTERVAL       = float(os.getenv("MQTT_INTERVAL", 2.0)) # segundos entre publicações
CLIENT_ID      = os.getenv("MQTT_CLIENT_ID", f"publisher-{random.randint(1000,9999)}")

# Tópicos disponíveis para publicação
TOPICS = [
    "sensor/temperature",
    "sensor/humidity",
    "device/001/data",
    "status/online",
]


# ──────────────────────────────────────────
# Callbacks do cliente MQTT
# ──────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    """Chamado quando a conexão com o broker é estabelecida."""
    codes = {
        0: "Conectado com sucesso",
        1: "Versão de protocolo incorreta",
        2: "Identificador inválido",
        3: "Broker indisponível",
        4: "Usuário/senha inválidos",
        5: "Não autorizado",
    }
    msg = codes.get(rc, f"Código desconhecido: {rc}")
    if rc == 0:
        log.info(f"✅ {msg} ao broker {BROKER_HOST}:{BROKER_PORT}")
    else:
        log.error(f"❌ Falha na conexão — {msg}")


def on_disconnect(client, userdata, rc):
    """Chamado quando a conexão é encerrada."""
    if rc != 0:
        log.warning(f"⚠️  Desconectado inesperadamente (rc={rc}). Tentando reconectar...")
    else:
        log.info("🔌 Desconectado do broker.")


def on_publish(client, userdata, mid):
    """Chamado quando uma mensagem é publicada com sucesso."""
    log.debug(f"📤 Mensagem publicada (mid={mid})")


# ──────────────────────────────────────────
# Gerador de Payload
# ──────────────────────────────────────────

def build_payload(topic: str) -> dict:
    """Gera um payload JSON realista baseado no tópico."""
    base = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "client_id": CLIENT_ID,
        "topic": topic,
    }

    if "temperature" in topic:
        base["value"] = round(random.uniform(18.0, 35.0), 2)
        base["unit"] = "°C"
    elif "humidity" in topic:
        base["value"] = round(random.uniform(30.0, 90.0), 2)
        base["unit"] = "%"
    elif "device" in topic:
        base["temp"] = round(random.uniform(20.0, 30.0), 2)
        base["hum"]  = round(random.uniform(40.0, 80.0), 2)
        base["status"] = "ok"
    else:
        base["status"] = "online"

    return base


# ──────────────────────────────────────────
# Loop principal de publicação
# ──────────────────────────────────────────

def run():
    # Cria o cliente com reconexão automática habilitada
    client = mqtt.Client(client_id=CLIENT_ID, clean_session=True)
    client.username_pw_set(USERNAME, PASSWORD)

    # Registra callbacks
    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish    = on_publish

    # Configura reconexão automática exponencial
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    log.info(f"🚀 Publisher iniciado | Broker: {BROKER_HOST}:{BROKER_PORT} | QoS: {QOS} | Intervalo: {INTERVAL}s")

    try:
        client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
        client.loop_start()  # inicia loop em thread separada

        while True:
            if client.is_connected():
                # Publica em um tópico aleatório da lista
                topic   = random.choice(TOPICS)
                payload = json.dumps(build_payload(topic))

                result = client.publish(topic, payload, qos=QOS, retain=False)

                if result.rc == mqtt.MQTT_ERR_SUCCESS:
                    log.info(f"📨 [{topic}] QoS={QOS} → {payload}")
                else:
                    log.warning(f"⚠️  Falha ao publicar em [{topic}] (rc={result.rc})")
            else:
                log.warning("🔄 Aguardando reconexão ao broker...")

            time.sleep(INTERVAL)

    except KeyboardInterrupt:
        log.info("🛑 Publisher encerrado pelo usuário.")
    except Exception as e:
        log.exception(f"💥 Erro inesperado: {e}")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run()
