#!/bin/bash
# scripts/test-connectivity.sh - Script para testar conectividade

echo "Testando conectividade do Kafka cluster..."

# Testar brokers
echo "Testando brokers:"
for broker in "broker-1:10092" "broker-2:10092" "broker-3:10092"; do
    echo -n "  $broker: "
    if kafka-broker-api-versions.sh --bootstrap-server $broker --command-config /etc/kafka/docker/client.properties --timeout 5000 > /dev/null 2>&1; then
        echo "✓ OK"
    else
        echo "✗ FALHA"
    fi
done

# Testar controllers (sem autenticação SASL)
echo "Testando controllers:"
for controller in "controller-1:9093" "controller-2:9093" "controller-3:9093"; do
    echo -n "  $controller: "
    if timeout 5 bash -c "</dev/tcp/${controller/:/ }" > /dev/null 2>&1; then
        echo "✓ OK"
    else
        echo "✗ FALHA"
    fi
done

# Listar tópicos
echo ""
echo "Tópicos disponíveis:"
kafka-topics.sh --bootstrap-server broker-1:10092 --command-config /etc/kafka/docker/client.properties --list 2>/dev/null || echo "Erro ao listar tópicos"

# Testar produção e consumo
echo ""
echo "Testando produção e consumo..."
TEST_TOPIC="test-connectivity-$(date +%s)"

# Criar tópico de teste
if kafka-topics.sh --bootstrap-server broker-1:10092 --command-config /etc/kafka/docker/client.properties --create --topic $TEST_TOPIC --partitions 1 --replication-factor 1 > /dev/null 2>&1; then
    echo "✓ Tópico de teste criado: $TEST_TOPIC"
    
    # Produzir mensagem
    echo "test-message-$(date)" | kafka-console-producer.sh --bootstrap-server broker-1:10092 --producer.config /etc/kafka/docker/client.properties --topic $TEST_TOPIC > /dev/null 2>&1
    
    if [ $? -eq 0 ]; then
        echo "✓ Mensagem produzida com sucesso"
        
        # Consumir mensagem
        MESSAGE=$(kafka-console-consumer.sh --bootstrap-server broker-1:10092 --consumer.config /etc/kafka/docker/client.properties --topic $TEST_TOPIC --from-beginning --max-messages 1 --timeout-ms 10000 2>/dev/null)
        
        if [ ! -z "$MESSAGE" ]; then
            echo "✓ Mensagem consumida com sucesso: $MESSAGE"
        else
            echo "✗ Falha ao consumir mensagem"
        fi
    else
        echo "✗ Falha ao produzir mensagem"
    fi
    
    # Limpar tópico de teste
    kafka-topics.sh --bootstrap-server broker-1:10092 --command-config /etc/kafka/docker/client.properties --delete --topic $TEST_TOPIC > /dev/null 2>&1
    echo "✓ Tópico de teste removido"
else
    echo "✗ Falha ao criar tópico de teste"
fi

echo ""
echo "Teste de conectividade concluído."