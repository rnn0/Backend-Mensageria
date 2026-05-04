#!/usr/bin/env python3
"""
load_test.py — Teste de carga e latência para MQTT
Simula N publishers simultâneos enviando mensagens em alta frequência.
"""

import paho.mqtt.client as mqtt
import threading
import json
import time
import os
import statistics
from datetime import datetime, timezone

BROKER_HOST  = os.getenv("MQTT_HOST", "localhost")
BROKER_PORT  = int(os.getenv("MQTT_PORT", 1883))
USERNAME     = os.getenv("MQTT_USER", "admin")
PASSWORD     = os.getenv("MQTT_PASS", "admin123")

NUM_PUBLISHERS  = int(os.getenv("LOAD_PUBLISHERS", 5))   # publishers simultâneos
MESSAGES_EACH   = int(os.getenv("LOAD_MESSAGES", 100))   # mensagens por publisher
QOS             = int(os.getenv("MQTT_QOS", 1))
TOPIC_PREFIX    = "loadtest"

# Resultados compartilhados
lock      = threading.Lock()
results   = {"sent": 0, "errors": 0, "latencies": []}
sub_lats  = []


def make_subscriber() -> mqtt.Client:
    """Cria um subscriber que mede latência de recebimento."""
    client = mqtt.Client(client_id="loadtest-sub", clean_session=True)
    client.username_pw_set(USERNAME, PASSWORD)

    def on_connect(c, *_):
        c.subscribe(f"{TOPIC_PREFIX}/#", qos=QOS)

    def on_message(c, userdata, msg):
        try:
            p   = json.loads(msg.payload.decode())
            ts  = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00"))
            lat = (datetime.now(timezone.utc) - ts).total_seconds() * 1000
            with lock:
                sub_lats.append(round(lat, 2))
        except Exception:
            pass

    client.on_connect = on_connect
    client.on_message = on_message
    return client


def publisher_worker(worker_id: int):
    """Cada thread roda um publisher independente."""
    client = mqtt.Client(client_id=f"loadtest-pub-{worker_id}", clean_session=True)
    client.username_pw_set(USERNAME, PASSWORD)
    client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    client.loop_start()

    for i in range(MESSAGES_EACH):
        topic   = f"{TOPIC_PREFIX}/worker{worker_id}/msg{i}"
        payload = json.dumps({
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "worker":    worker_id,
            "seq":       i,
            "data":      "x" * 64,  # payload ~64 bytes
        })
        r = client.publish(topic, payload, qos=QOS)
        with lock:
            if r.rc == mqtt.MQTT_ERR_SUCCESS:
                results["sent"] += 1
            else:
                results["errors"] += 1

    client.loop_stop()
    client.disconnect()


def run():
    print("=" * 55)
    print(f"  🔥  TESTE DE CARGA MQTT")
    print(f"     Publishers : {NUM_PUBLISHERS}")
    print(f"     Mensagens  : {MESSAGES_EACH} por publisher")
    print(f"     Total      : {NUM_PUBLISHERS * MESSAGES_EACH}")
    print(f"     QoS        : {QOS}")
    print("=" * 55)

    # Inicia subscriber para medir latência
    sub = make_subscriber()
    sub.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
    sub.loop_start()
    time.sleep(1)  # aguarda subscrição

    # Dispara publishers em paralelo
    threads = [
        threading.Thread(target=publisher_worker, args=(i,))
        for i in range(NUM_PUBLISHERS)
    ]

    start = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - start

    time.sleep(2)  # aguarda subscriber processar
    sub.loop_stop()
    sub.disconnect()

    # Relatório final
    total_msgs = NUM_PUBLISHERS * MESSAGES_EACH
    throughput = round(results["sent"] / elapsed, 2)

    print("\n" + "=" * 55)
    print("  📊  RESULTADOS DO TESTE DE CARGA")
    print("=" * 55)
    print(f"  Tempo total   : {round(elapsed, 2)}s")
    print(f"  Enviadas      : {results['sent']} / {total_msgs}")
    print(f"  Erros         : {results['errors']}")
    print(f"  Throughput    : {throughput} msg/s")

    if sub_lats:
        print(f"\n  Latência (subscriber):")
        print(f"    Amostras  : {len(sub_lats)}")
        print(f"    Média     : {round(statistics.mean(sub_lats), 2)}ms")
        print(f"    Mediana   : {round(statistics.median(sub_lats), 2)}ms")
        print(f"    Mín       : {round(min(sub_lats), 2)}ms")
        print(f"    Máx       : {round(max(sub_lats), 2)}ms")
        if len(sub_lats) > 1:
            print(f"    StdDev    : {round(statistics.stdev(sub_lats), 2)}ms")

    print("=" * 55)


if __name__ == "__main__":
    run()
