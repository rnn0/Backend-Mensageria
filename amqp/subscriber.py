"""
AMQP Subscriber (Consumer) — RabbitMQ (pika)
Vincula filas a Direct Exchange e Topic Exchange e processa mensagens.
"""

import pika
import json
import logging
import os
import time
from datetime import datetime, timezone

# ──────────────────────────────────────────
# Logs
# ──────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [AMQP-SUB] %(levelname)s — %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("amqp_subscriber.log")],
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
PREFETCH_COUNT = int(os.getenv("AMQP_PREFETCH", 10))  # mensagens por consumer

DIRECT_EXCHANGE = "sensor.direct"
TOPIC_EXCHANGE  = "sensor.topic"

# Mapeamento: fila → exchange → binding_keys
QUEUE_BINDINGS = [
    # Direct Exchange — chave exata
    {
        "queue":    "q.direct.temperature",
        "exchange": DIRECT_EXCHANGE,
        "keys":     ["sensor.temperature"],
        "type":     "direct",
    },
    {
        "queue":    "q.direct.all_sensors",
        "exchange": DIRECT_EXCHANGE,
        "keys":     ["sensor.temperature", "sensor.humidity"],
        "type":     "direct",
    },
    # Topic Exchange — wildcards (* = 1 palavra, # = N palavras)
    {
        "queue":    "q.topic.all_sensors",
        "exchange": TOPIC_EXCHANGE,
        "keys":     ["sensor.#"],        # tudo que começa com "sensor."
        "type":     "topic",
    },
    {
        "queue":    "q.topic.alerts",
        "exchange": TOPIC_EXCHANGE,
        "keys":     ["alert.*"],         # qualquer alerta de 1 palavra
        "type":     "topic",
    },
    {
        "queue":    "q.topic.all",
        "exchange": TOPIC_EXCHANGE,
        "keys":     ["#"],               # captura TUDO
        "type":     "topic",
    },
]

# Contadores globais
stats = {"processed": 0, "errors": 0}


# ──────────────────────────────────────────
# Utilitários
# ──────────────────────────────────────────

def compute_latency(payload: dict) -> float | None:
    ts = payload.get("timestamp")
    if not ts:
        return None
    try:
        sent = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return round((datetime.now(timezone.utc) - sent).total_seconds() * 1000, 2)
    except Exception:
        return None


def connect() -> pika.BlockingConnection:
    creds  = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        virtual_host=RABBITMQ_VHOST,
        credentials=creds,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    conn = pika.BlockingConnection(params)
    log.info(f"✅ Conectado ao RabbitMQ {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    return conn


def setup_topology(channel):
    """Declara exchanges, filas e bindings."""
    declared_exchanges = set()

    for binding in QUEUE_BINDINGS:
        exchange = binding["exchange"]
        ex_type  = binding["type"]

        # Declara o exchange apenas uma vez
        if exchange not in declared_exchanges:
            channel.exchange_declare(exchange=exchange, exchange_type=ex_type, durable=True)
            log.info(f"📌 Exchange: [{exchange}] tipo={ex_type}")
            declared_exchanges.add(exchange)

        # Declara a fila (durable = sobrevive ao restart)
        queue = binding["queue"]
        channel.queue_declare(queue=queue, durable=True)
        log.info(f"📂 Fila declarada: [{queue}]")

        # Cria bindings
        for key in binding["keys"]:
            channel.queue_bind(exchange=exchange, queue=queue, routing_key=key)
            log.info(f"🔗 Binding: [{queue}] ← Exchange=[{exchange}] Key=[{key}]")


# ──────────────────────────────────────────
# Callback de Mensagem
# ──────────────────────────────────────────

def make_callback(queue_name: str):
    """Fábrica de callbacks — cada fila tem seu próprio handler."""
    def callback(ch, method, properties, body):
        stats["processed"] += 1
        try:
            raw     = body.decode("utf-8")
            payload = json.loads(raw)
            latency = compute_latency(payload)
            lat_str = f"{latency}ms" if latency else "N/A"

            log.info(
                f"📥 [{queue_name}] rk={method.routing_key} "
                f"latência={lat_str} | {raw}"
            )

            # Acknowledge → remove da fila após processamento
            ch.basic_ack(delivery_tag=method.delivery_tag)

            if stats["processed"] % 10 == 0:
                log.info(f"📊 Processadas: {stats['processed']} | Erros: {stats['errors']}")

        except json.JSONDecodeError:
            log.warning(f"⚠️  [{queue_name}] Payload não-JSON: {body}")
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            stats["errors"] += 1
            log.error(f"💥 Erro no handler [{queue_name}]: {e}")
            # Nack com requeue=False → vai para dead-letter (se configurado)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    return callback


# ──────────────────────────────────────────
# Execução com reconexão automática
# ──────────────────────────────────────────

def run():
    log.info(f"🚀 AMQP Subscriber | Broker: {RABBITMQ_HOST}:{RABBITMQ_PORT}")

    while True:
        connection = None
        try:
            connection = connect()
            channel    = connection.channel()

            # QoS — limita mensagens não-acked por consumer
            channel.basic_qos(prefetch_count=PREFETCH_COUNT)

            setup_topology(channel)

            # Registra consumer em cada fila
            for binding in QUEUE_BINDINGS:
                queue = binding["queue"]
                channel.basic_consume(
                    queue=queue,
                    on_message_callback=make_callback(queue),
                    auto_ack=False,  # ack manual para garantia de entrega
                )
                log.info(f"👂 Consumindo fila: [{queue}]")

            log.info("⏳ Aguardando mensagens... (Ctrl+C para encerrar)")
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as e:
            log.warning(f"⚠️  Conexão perdida: {e}. Reconectando em 5s...")
            time.sleep(5)
        except KeyboardInterrupt:
            log.info("🛑 Subscriber encerrado pelo usuário.")
            log.info(f"📊 Total processado: {stats['processed']} | Erros: {stats['errors']}")
            break
        except Exception as e:
            log.exception(f"💥 Erro inesperado: {e}. Reconectando em 5s...")
            time.sleep(5)
        finally:
            if connection and not connection.is_closed:
                try:
                    connection.close()
                except Exception:
                    pass


if __name__ == "__main__":
    run()
