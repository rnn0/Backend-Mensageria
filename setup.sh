#!/bin/bash
# setup.sh — Configura senha do Mosquitto e inicia os brokers
set -e

echo "════════════════════════════════════════"
echo "  🚀  Setup Backend de Mensageria"
echo "════════════════════════════════════════"

# ── Cria o arquivo de senhas do Mosquitto ──
echo ""
echo "📋 Gerando arquivo de senhas do Mosquitto..."
mkdir -p config

# Gera hash da senha "admin123" para o usuário "admin"
# Requer mosquitto instalado localmente OU usa Docker para gerar
if command -v mosquitto_passwd &> /dev/null; then
    mosquitto_passwd -b -c config/passwd admin admin123
    mosquitto_passwd -b    config/passwd devuser dev456
    echo "✅ Arquivo config/passwd criado com usuários: admin, devuser"
else
    echo "⚠️  mosquitto_passwd não encontrado localmente."
    echo "    Gerando via Docker..."
    docker run --rm -v "$(pwd)/config:/mosquitto/config" \
        eclipse-mosquitto:latest \
        sh -c "mosquitto_passwd -b -c /mosquitto/config/passwd admin admin123 && \
               mosquitto_passwd -b    /mosquitto/config/passwd devuser dev456"
    echo "✅ Arquivo config/passwd criado via Docker."
fi

# ── Cria diretórios necessários ────────────
mkdir -p config mosquitto/data mosquitto/log
echo "✅ Diretórios criados."

# ── Sobe os containers ────────────────────
echo ""
echo "🐳 Iniciando containers Docker..."
docker compose up -d mosquitto rabbitmq

echo ""
echo "⏳ Aguardando brokers ficarem saudáveis..."
sleep 5

echo ""
echo "📊 Status dos containers:"
docker compose ps

echo ""
echo "════════════════════════════════════════"
echo "  ✅  Brokers prontos!"
echo ""
echo "  MQTT  (Mosquitto) : localhost:1883"
echo "  AMQP  (RabbitMQ)  : localhost:5672"
echo "  Admin (RabbitMQ)  : http://localhost:15672"
echo "                      user: admin / admin123"
echo ""
echo "  Para iniciar os clientes:"
echo "    docker compose up -d"
echo ""
echo "  Para ver os logs:"
echo "    docker compose logs -f"
echo "════════════════════════════════════════"
