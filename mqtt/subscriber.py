"""
MQTT Subscriber — Eclipse Mosquitto
Escuta múltiplos tópicos, registra logs detalhados e mede latência.
"""

import paho.mqtt.client as mqtt
import json
import logging
import os
import time
import random
from datetime import datetime, timezone

# ──────────────────────────────────────────
# Configuração de Logs
# ──────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SUBSCRIBER] %(levelname)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("subscriber.log"),
    ],
)
log = logging.getLogger(__name__)

# ──────────────────────────────────────────
# Configurações
# ──────────────────────────────────────────
BROKER_HOST = os.getenv("MQTT_HOST", "localhost")
BROKER_PORT = int(os.getenv("MQTT_PORT", 1883))
USERNAME    = os.getenv("MQTT_USER", "admin")
PASSWORD    = os.getenv("MQTT_PASS", "admin123")
QOS         = int(os.getenv("MQTT_QOS", 1))
CLIENT_ID   = os.getenv("MQTT_CLIENT_ID", f"subscriber-{random.randint(1000,9999)}")

# Tópicos com wildcard (# = múltiplos níveis, + = nível único)
SUBSCRIPTIONS = [
    ("sensor/#",       QOS),   # todos os sensores
    ("device/+/data",  QOS),   # qualquer device → /data
    ("status/online",  0),     # status com QoS 0
]

# Estatísticas em memória
stats = {"received": 0, "errors": 0, "latencies": []}


# ──────────────────────────────────────────
# Medição de Latência
# ──────────────────────────────────────────

def compute_latency(payload: dict) -> float | None:
    """Calcula a latência em ms entre publicação e recebimento."""
    ts = payload.get("timestamp")
    if not ts:
        return None
    try:
        sent_at = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        now     = datetime.now(timezone.utc)
        return round((now - sent_at).total_seconds() * 1000, 2)
    except Exception:
        return None


# ──────────────────────────────────────────
# Callbacks
# ──────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info(f"✅ Conectado ao broker {BROKER_HOST}:{BROKER_PORT}")
        # Re-subscribe a cada reconexão (garante resiliência)
        for topic, qos in SUBSCRIPTIONS:
            client.subscribe(topic, qos=qos)
            log.info(f"📋 Inscrito em [{topic}] com QoS={qos}")
    else:
        log.error(f"❌ Falha na conexão (rc={rc})")


def on_disconnect(client, userdata, rc):
    if rc != 0:
        log.warning(f"⚠️  Desconectado inesperadamente (rc={rc}). Reconectando...")
    else:
        log.info("🔌 Desconectado.")


def on_message(client, userdata, msg):
    """Processamento de cada mensagem recebida."""
    stats["received"] += 1

    try:
        raw     = msg.payload.decode("utf-8")
        payload = json.loads(raw)

        latency = compute_latency(payload)
        if latency is not None:
            stats["latencies"].append(latency)

        lat_str = f"latência={latency}ms" if latency else "latência=N/A"
        log.info(
            f"📥 [{msg.topic}] QoS={msg.qos} retain={msg.retain} "
            f"| {lat_str} | payload={raw}"
        )

        # Exibe estatísticas a cada 10 mensagens
        if stats["received"] % 10 == 0:
            _print_stats()

    except json.JSONDecodeError:
        # Payload não-JSON (texto simples)
        log.info(f"📥 [{msg.topic}] QoS={msg.qos} | texto='{msg.payload.decode()}'")
    except Exception as e:
        stats["errors"] += 1
        log.error(f"💥 Erro ao processar mensagem: {e}")


def on_subscribe(client, userdata, mid, granted_qos):
    log.debug(f"🔔 Subscription confirmada (mid={mid}, qos={granted_qos})")


# ──────────────────────────────────────────
# Relatório de Estatísticas
# ──────────────────────────────────────────

def _print_stats():
    lats = stats["latencies"]
    avg  = round(sum(lats) / len(lats), 2) if lats else 0
    mn   = round(min(lats), 2)             if lats else 0
    mx   = round(max(lats), 2)             if lats else 0
    log.info(
        f"📊 Estatísticas | Recebidas: {stats['received']} | Erros: {stats['errors']} "
        f"| Latência: avg={avg}ms min={mn}ms max={mx}ms"
    )


# ──────────────────────────────────────────
# Execução
# ──────────────────────────────────────────

def run():
    client = mqtt.Client(client_id=CLIENT_ID, clean_session=False)  # sessão persistente
    client.username_pw_set(USERNAME, PASSWORD)

    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_message    = on_message
    client.on_subscribe  = on_subscribe

    client.reconnect_delay_set(min_delay=1, max_delay=30)

    log.info(f"🚀 Subscriber iniciado | Broker: {BROKER_HOST}:{BROKER_PORT} | QoS: {QOS}")

    try:
        client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
        client.loop_forever()  # bloqueia e reconecta automaticamente
    except KeyboardInterrupt:
        log.info("🛑 Subscriber encerrado pelo usuário.")
        _print_stats()
    except Exception as e:
        log.exception(f"💥 Erro inesperado: {e}")
    finally:
        client.disconnect()


if __name__ == "__main__":
    run()
