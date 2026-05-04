#!/usr/bin/env python3
"""
monitor.py — Monitor em tempo real de mensagens MQTT e AMQP
Exibe um dashboard simples no terminal com estatísticas ao vivo.
"""

import paho.mqtt.client as mqtt
import threading
import json
import os
import time
from datetime import datetime
from collections import defaultdict

BROKER_HOST = os.getenv("MQTT_HOST", "localhost")
BROKER_PORT = int(os.getenv("MQTT_PORT", 1883))
USERNAME    = os.getenv("MQTT_USER", "admin")
PASSWORD    = os.getenv("MQTT_PASS", "admin123")

# Estado compartilhado entre threads
lock    = threading.Lock()
metrics = {
    "total":    0,
    "by_topic": defaultdict(int),
    "last_msg": {},
    "started":  datetime.utcnow(),
}


def on_connect(client, userdata, flags, rc):
    if rc == 0:
        client.subscribe("#", qos=1)  # assina TODOS os tópicos
        print(f"\n✅ Monitor conectado ao broker {BROKER_HOST}:{BROKER_PORT}")
        print("📡 Monitorando TODOS os tópicos (#)...\n")
    else:
        print(f"❌ Falha na conexão (rc={rc})")


def on_message(client, userdata, msg):
    topic = msg.topic
    try:
        payload = json.loads(msg.payload.decode())
    except Exception:
        payload = msg.payload.decode()

    with lock:
        metrics["total"] += 1
        metrics["by_topic"][topic] += 1
        metrics["last_msg"][topic] = {
            "payload": payload,
            "qos":     msg.qos,
            "retain":  msg.retain,
            "time":    datetime.utcnow().strftime("%H:%M:%S"),
        }


def print_dashboard():
    """Imprime o dashboard a cada 5 segundos."""
    while True:
        time.sleep(5)
        with lock:
            elapsed = (datetime.utcnow() - metrics["started"]).seconds or 1
            rate    = round(metrics["total"] / elapsed, 2)

            print("\n" + "═" * 60)
            print(f"  📊  MONITOR DE MENSAGERIA  —  {datetime.utcnow().strftime('%H:%M:%S')}")
            print("═" * 60)
            print(f"  Total recebido : {metrics['total']}")
            print(f"  Taxa média     : {rate} msg/s")
            print(f"  Tópicos ativos : {len(metrics['by_topic'])}")
            print()
            print("  TÓPICOS (mensagens recebidas):")
            for topic, count in sorted(metrics["by_topic"].items(), key=lambda x: -x[1]):
                last = metrics["last_msg"].get(topic, {})
                t    = last.get("time", "—")
                print(f"    [{count:>4}]  {topic}  (último: {t})")
            print("═" * 60)


def run():
    client = mqtt.Client(client_id="monitor-dashboard", clean_session=True)
    client.username_pw_set(USERNAME, PASSWORD)
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    print("🖥️  Monitor de Mensageria iniciando...")
    print(f"    Broker: {BROKER_HOST}:{BROKER_PORT}")

    # Thread do dashboard
    t = threading.Thread(target=print_dashboard, daemon=True)
    t.start()

    try:
        client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n🛑 Monitor encerrado.")
    finally:
        client.disconnect()


if __name__ == "__main__":
    run()
