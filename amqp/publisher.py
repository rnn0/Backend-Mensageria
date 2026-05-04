"""
AMQP Publisher — RabbitMQ (pika)
Demonstra Direct Exchange e Topic Exchange conforme os slides AMQP.
"""

import pika
import json
import logging
import os
import time
import random
from datetime import datetime

# ──────────────────────────────────────────
# Logs
# ──────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [AMQP-PUB] %(levelname)s — %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("amqp_publisher.log")],
)
log = logging.getLogger(__name__)

# ──────────────────────────────────────────
# Configurações
# ──────────────────────────────────────────
RABBITMQ_HOST  = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT  = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER  = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS  = os.getenv("RABBITMQ_PASS", "admin123")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")
INTERVAL       = float(os.getenv("AMQP_INTERVAL", 2.0))

# Exchanges declarados
DIRECT_EXCHANGE = "sensor.direct"   # Direct Exchange — routing_key exata
TOPIC_EXCHANGE  = "sensor.topic"    # Topic Exchange  — padrões com * e #

# Routing keys para Direct Exchange
DIRECT_KEYS = ["sensor.temperature", "sensor.humidity", "device.status"]

# Routing keys para Topic Exchange (compatíveis com wildcards)
TOPIC_KEYS = [
    "sensor.temperature.zone1",
    "sensor.humidity.zone2",
    "device.001.data",
    "alert.critical",
]


def connect() -> pika.BlockingConnection:
    """Cria e retorna uma conexão autenticada ao RabbitMQ."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        virtual_host=RABBITMQ_VHOST,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    conn = pika.BlockingConnection(params)
    log.info(f"✅ Conectado ao RabbitMQ {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    return conn


def setup_exchanges(channel: pika.adapters.blocking_connection.BlockingChannel):
    """Declara os exchanges (idempotente — safe para re-execução)."""
    # Direct Exchange
    channel.exchange_declare(
        exchange=DIRECT_EXCHANGE,
        exchange_type="direct",
        durable=True,   # persiste após restart do broker
    )
    log.info(f"📌 Exchange declarado: [{DIRECT_EXCHANGE}] tipo=direct")

    # Topic Exchange
    channel.exchange_declare(
        exchange=TOPIC_EXCHANGE,
        exchange_type="topic",
        durable=True,
    )
    log.info(f"📌 Exchange declarado: [{TOPIC_EXCHANGE}] tipo=topic")


def build_payload(routing_key: str) -> str:
    """Gera payload JSON baseado na routing key."""
    data = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "routing_key": routing_key,
    }
    if "temperature" in routing_key:
        data["value"] = round(random.uniform(18.0, 35.0), 2)
        data["unit"]  = "°C"
    elif "humidity" in routing_key:
        data["value"] = round(random.uniform(30.0, 90.0), 2)
        data["unit"]  = "%"
    elif "alert" in routing_key:
        data["level"]   = "critical"
        data["message"] = "Temperatura acima do limite!"
    else:
        data["status"] = "ok"
        data["uptime"] = random.randint(0, 86400)
    return json.dumps(data)


def publish_message(channel, exchange: str, routing_key: str, exchange_type: str):
    """Publica uma mensagem persistente em um exchange."""
    payload = build_payload(routing_key)

    # Propriedades com delivery_mode=2 → mensagem persistente no disco
    props = pika.BasicProperties(
        content_type="application/json",
        delivery_mode=2,  # persistente
    )

    channel.basic_publish(
        exchange=exchange,
        routing_key=routing_key,
        body=payload,
        properties=props,
    )
    log.info(f"📨 [{exchange_type.upper()}] Exchange={exchange} | Key={routing_key} → {payload}")


def run():
    connection = None
    channel    = None

    log.info(f"🚀 AMQP Publisher | Broker: {RABBITMQ_HOST}:{RABBITMQ_PORT} | Intervalo: {INTERVAL}s")

    try:
        connection = connect()
        channel    = connection.channel()

        # Configura confirmação de publicação (publisher confirms)
        channel.confirm_delivery()

        setup_exchanges(channel)

        round_counter = 0
        while True:
            round_counter += 1
            log.info(f"── Rodada {round_counter} ──────────────────────")

            # Publica via Direct Exchange
            dk = random.choice(DIRECT_KEYS)
            publish_message(channel, DIRECT_EXCHANGE, dk, "direct")

            # Publica via Topic Exchange
            tk = random.choice(TOPIC_KEYS)
            publish_message(channel, TOPIC_EXCHANGE, tk, "topic")

            time.sleep(INTERVAL)

    except pika.exceptions.AMQPConnectionError as e:
        log.error(f"❌ Erro de conexão AMQP: {e}")
    except KeyboardInterrupt:
        log.info("🛑 Publisher encerrado pelo usuário.")
    except Exception as e:
        log.exception(f"💥 Erro inesperado: {e}")
    finally:
        if connection and not connection.is_closed:
            connection.close()
            log.info("🔌 Conexão AMQP encerrada.")


if __name__ == "__main__":
    run()
