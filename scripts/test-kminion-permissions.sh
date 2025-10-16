#!/bin/bash

echo "==========================="
echo "Testando permissões KMinion"
echo "==========================="

KAFKA_DIR="/opt/kafka/bin"
BOOTSTRAP_SERVERS="broker-1:10092,broker-2:10092,broker-3:10092"

# Criar arquivo de configuração temporário para testes
cat > /tmp/kminion-test.properties << EOF
bootstrap.servers=${BOOTSTRAP_SERVERS}
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="kminion" password="kminion-secret";
client.id=kminion-test
EOF

echo "1. Testando conexão básica..."
timeout 10 $KAFKA_DIR/kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config /tmp/kminion-test.properties
if [ $? -eq 0 ]; then
    echo "✅ Conexão básica OK"
else
    echo "❌ Falha na conexão básica"
    exit 1
fi

echo "2. Testando listagem de tópicos..."
$KAFKA_DIR/kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config /tmp/kminion-test.properties --list
if [ $? -eq 0 ]; then
    echo "✅ Listagem de tópicos OK"
else
    echo "❌ Falha na listagem de tópicos"
fi

echo "3. Testando criação do tópico de teste..."
$KAFKA_DIR/kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config /tmp/kminion-test.properties \
    --create --topic __kminion_end_to_end --partitions 3 --replication-factor 3 --if-not-exists
if [ $? -eq 0 ]; then
    echo "✅ Criação/verificação do tópico de teste OK"
else
    echo "❌ Falha na criação do tópico de teste"
fi

echo "4. Testando produção de mensagem..."
echo "test-message-$(date)" | $KAFKA_DIR/kafka-console-producer.sh \
    --bootstrap-server $BOOTSTRAP_SERVERS --producer.config /tmp/kminion-test.properties \
    --topic __kminion_end_to_end
if [ $? -eq 0 ]; then
    echo "✅ Produção de mensagem OK"
else
    echo "❌ Falha na produção de mensagem"
fi

echo "5. Testando consumo de mensagem (timeout em 10s)..."
timeout 10 $KAFKA_DIR/kafka-console-consumer.sh \
    --bootstrap-server $BOOTSTRAP_SERVERS --consumer.config /tmp/kminion-test.properties \
    --topic __kminion_end_to_end --group kminion-e2e-test --from-beginning --max-messages 1
if [ $? -eq 0 ]; then
    echo "✅ Consumo de mensagem OK"
else
    echo "⚠️  Timeout no consumo (pode ser normal se não houver mensagens)"
fi

echo "6. Testando listagem de consumer groups..."
$KAFKA_DIR/kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config /tmp/kminion-test.properties --list
if [ $? -eq 0 ]; then
    echo "✅ Listagem de consumer groups OK"
else
    echo "❌ Falha na listagem de consumer groups"
fi

echo "7. Verificando ACLs aplicadas..."
$KAFKA_DIR/kafka-acls.sh --bootstrap-server $BOOTSTRAP_SERVERS \
    --command-config /etc/kafka/docker/client.properties \
    --list --principal "User:kminion"

echo "8. Limpeza..."
rm -f /tmp/kminion-test.properties

echo "==========================="
echo "Teste de permissões concluído"
echo "==========================="