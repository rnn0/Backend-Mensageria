# 📡 Backend de Mensageria — MQTT + AMQP

Projeto completo de mensageria com **Eclipse Mosquitto (MQTT)** e **RabbitMQ (AMQP)**.

---

## Estrutura do Projeto

```
messaging-backend/
├── mqtt/
│   ├── publisher.py       # Publica mensagens JSON com QoS configurável
│   └── subscriber.py      # Escuta tópicos com wildcards e mede latência
├── amqp/
│   ├── publisher.py       # Publica em Direct Exchange e Topic Exchange
│   └── subscriber.py      # Consome filas com bindings configurados
├── scripts/
│   ├── monitor.py         # Dashboard em tempo real de mensagens MQTT
│   └── load_test.py       # Teste de carga com N publishers simultâneos
├── config/
│   └── mosquitto.conf     # Configuração completa do broker Mosquitto
├── docker/
│   └── Dockerfile.python  # Imagem Python para publishers/subscribers
├── docker-compose.yml     # Orquestração completa de todos os serviços
├── requirements.txt       # paho-mqtt + pika
├── setup.sh               # Script de inicialização automática
└── README.md
```

---

## Início Rápido com Docker

### 1. Clonar / entrar no diretório

```bash
cd messaging-backend
```

### 2. Rodar o setup automático

```bash
chmod +x setup.sh
./setup.sh
```

O script irá:
- Criar o arquivo de senhas do Mosquitto (`config/passwd`)
- Subir os brokers Mosquitto e RabbitMQ
- Aguardar os health checks

### 3. Subir todos os serviços

```bash
docker compose up -d
```

### 4. Verificar logs

```bash
docker compose logs -f mqtt_publisher mqtt_subscriber
docker compose logs -f amqp_publisher amqp_subscriber
```

---

## Rodar Localmente (sem Docker)

### Pré-requisitos

```bash
pip install -r requirements.txt
# Mosquitto rodando em localhost:1883
# RabbitMQ rodando em localhost:5672
```

### MQTT

```bash
# Terminal 1 — Subscriber
python mqtt/subscriber.py

# Terminal 2 — Publisher
python mqtt/publisher.py

# Terminal 3 — Monitor (opcional)
python scripts/monitor.py
```

### AMQP

```bash
# Terminal 1
python amqp/subscriber.py

# Terminal 2
python amqp/publisher.py
```

---

## Variáveis de Ambiente

| Variável          | Padrão      | Descrição                        |
|-------------------|-------------|----------------------------------|
| `MQTT_HOST`       | localhost   | Host do broker Mosquitto         |
| `MQTT_PORT`       | 1883        | Porta TCP do MQTT                |
| `MQTT_USER`       | admin       | Usuário Mosquitto                |
| `MQTT_PASS`       | admin123    | Senha Mosquitto                  |
| `MQTT_QOS`        | 1           | Nível de QoS (0, 1 ou 2)        |
| `MQTT_INTERVAL`   | 2.0         | Intervalo entre publicações (s)  |
| `RABBITMQ_HOST`   | localhost   | Host do RabbitMQ                 |
| `RABBITMQ_PORT`   | 5672        | Porta AMQP                       |
| `RABBITMQ_USER`   | admin       | Usuário RabbitMQ                 |
| `RABBITMQ_PASS`   | admin123    | Senha RabbitMQ                   |
| `AMQP_PREFETCH`   | 10          | Mensagens não-acked por consumer |
| `LOAD_PUBLISHERS` | 5           | Publishers no teste de carga     |
| `LOAD_MESSAGES`   | 100         | Mensagens por publisher          |

---

## Cenários de Teste

### 1. Perda de Conexão (Resiliência)

```bash
# Parar o broker Mosquitto
docker stop mosquitto

# Observe os logs dos clientes — tentarão reconectar automaticamente
docker compose logs -f mqtt_publisher mqtt_subscriber

# Reiniciar
docker start mosquitto
```

**O que validar:**
- Reconexão automática com backoff exponencial
- Mensagens QoS 1/2 entregues após retorno (persistence=true)
- Logs de reconexão em `/mosquitto/log/mosquitto.log`

---

### 2. Alta Taxa de Mensagens

```bash
# Teste de carga: 5 publishers × 100 mensagens = 500 msgs
python scripts/load_test.py

# Personalizável
LOAD_PUBLISHERS=10 LOAD_MESSAGES=500 MQTT_QOS=0 python scripts/load_test.py
```

---

### 3. Monitoramento em Tempo Real

```bash
python scripts/monitor.py
```

Dashboard exibido a cada 5s com contagem por tópico e taxa de mensagens.

---

### 4. Testar QoS Manualmente

```bash
# QoS 0 — Fire and forget
mosquitto_pub -h localhost -u admin -P admin123 \
  -t "sensor/temp" -m '{"value":25.4}' -q 0

# QoS 1 — At least once
mosquitto_pub -h localhost -u admin -P admin123 \
  -t "sensor/temp" -m '{"value":25.4}' -q 1

# QoS 2 — Exactly once
mosquitto_pub -h localhost -u admin -P admin123 \
  -t "sensor/temp" -m '{"value":25.4}' -q 2

# Subscribe com wildcards
mosquitto_sub -h localhost -u admin -P admin123 \
  -t "sensor/#" -t "device/+/data" -v
```

---

## Arquitetura AMQP — Exchanges

### Direct Exchange (`sensor.direct`)

```
Publisher → [sensor.direct] → routing_key exata → Fila
```

| Routing Key          | Fila destino            |
|----------------------|-------------------------|
| `sensor.temperature` | `q.direct.temperature`  |
| `sensor.temperature` | `q.direct.all_sensors`  |
| `sensor.humidity`    | `q.direct.all_sensors`  |

### Topic Exchange (`sensor.topic`)

```
Publisher → [sensor.topic] → padrão wildcard → Fila(s)
```

| Binding Pattern | Fila destino          | Captura                          |
|-----------------|-----------------------|----------------------------------|
| `sensor.#`      | `q.topic.all_sensors` | Tudo que começa com "sensor."    |
| `alert.*`       | `q.topic.alerts`      | Alertas de 1 palavra             |
| `#`             | `q.topic.all`         | TODAS as mensagens               |

---

## Acessos

| Serviço          | URL / Porta                     | Credenciais           |
|------------------|---------------------------------|-----------------------|
| Mosquitto MQTT   | `localhost:1883`                | admin / admin123      |
| Mosquitto WS     | `ws://localhost:9001`           | admin / admin123      |
| RabbitMQ AMQP    | `localhost:5672`                | admin / admin123      |
| RabbitMQ UI      | http://localhost:15672          | admin / admin123      |

---

## Troubleshooting

| Erro                        | Causa                     | Solução                                      |
|-----------------------------|---------------------------|----------------------------------------------|
| `Connection refused`        | Broker fora do ar         | `docker compose ps` → verificar status       |
| `Not authorized`            | Credenciais erradas        | Verificar `MQTT_USER` / `MQTT_PASS`          |
| `Address already in use`    | Porta 1883 ocupada        | `lsof -i :1883` → encerrar processo          |
| `AMQPConnectionError`       | RabbitMQ indisponível     | `docker compose logs rabbitmq`               |
