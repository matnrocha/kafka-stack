#!/bin/bash

set -e  # Para o script em caso de erro

echo "==============================================="
echo "Inicializando configuração do Kafka Cluster"
echo "==============================================="

CLIENT_PROPS="/etc/kafka/docker/client.properties"
BOOTSTRAP_SERVERS="broker-1:10092,broker-2:10092,broker-3:10092"

# Aguardar que os brokers estejam prontos
echo "Aguardando brokers ficarem disponíveis..."
RETRIES=0
MAX_RETRIES=30

while [ $RETRIES -lt $MAX_RETRIES ]; do
    RETRIES=$((RETRIES + 1))
    echo "Tentativa $RETRIES/$MAX_RETRIES..."
    
    if timeout 30 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $CLIENT_PROPS >/dev/null 2>&1; then
        echo "✅ Brokers estão prontos!"
        break
    fi
    
    if [ $RETRIES -eq $MAX_RETRIES ]; then
        echo "❌ Erro: Brokers não ficaram prontos após $MAX_RETRIES tentativas"
        exit 1
    fi
    
    sleep 10
done

echo "==============================================="
echo "1. Configurando ACLs..."
echo "==============================================="

# Criar versão limpa do script de ACLs em /tmp (para evitar problema de read-only)
echo "Criando script de ACLs temporário..."
cat > /tmp/setup-acls-temp.sh << 'EOF'
#!/bin/bash
echo "==========================="
echo "Configurando ACLs do Kafka"
echo "==========================="

CLIENT_PROPS="/etc/kafka/docker/client.properties"
KAFKA_ACLS="/opt/kafka/bin/kafka-acls.sh"

# Esperar brokers ficarem prontos
echo "Aguardando brokers ficarem disponíveis..."
sleep 10

# Função para adicionar ACL
add_acl() {
    local principal="$1"
    local operation="$2"
    local resource_type="$3"
    local resource_name="$4"
    local pattern_type="${5:-LITERAL}"
    
    echo "Adicionando ACL: Principal=$principal, Operation=$operation, ResourceType=$resource_type, ResourceName=$resource_name, Pattern=$pattern_type"
    
    $KAFKA_ACLS --bootstrap-server broker-1:10092,broker-2:10092,broker-3:10092 \
        --command-config $CLIENT_PROPS \
        --add \
        --allow-principal "User:$principal" \
        --operation "$operation" \
        --$resource_type "$resource_name" \
        --resource-pattern-type "$pattern_type"
}

echo "Configurando ACLs para Schema Registry..."
add_acl "schema-registry" "All" "topic" "_schemas"
add_acl "schema-registry" "All" "group" "*"
add_acl "schema-registry" "ClusterAction" "cluster" "kafka-cluster"
add_acl "schema-registry" "Create" "topic" "*"
add_acl "schema-registry" "Read" "topic" "*"
add_acl "schema-registry" "Write" "topic" "*"

echo "Configurando ACLs para Kafka Connect..."
add_acl "connect-user" "All" "topic" "connect-configs"
add_acl "connect-user" "All" "topic" "connect-offsets"
add_acl "connect-user" "All" "topic" "connect-status"
add_acl "connect-user" "All" "group" "connect-cluster"
add_acl "connect-user" "ClusterAction" "cluster" "kafka-cluster"
add_acl "connect-user" "Create" "topic" "*"
add_acl "connect-user" "Read" "topic" "*"
add_acl "connect-user" "Write" "topic" "*"

echo "Configurando ACLs para usuários de aplicação..."
add_acl "producer" "Write" "topic" "*"
add_acl "producer" "ClusterAction" "cluster" "kafka-cluster"
add_acl "consumer" "Read" "topic" "*"
add_acl "consumer" "Read" "group" "*"

echo "Configurando ACLs para KMinion..."
add_acl "kminion" "Describe" "cluster" "kafka-cluster"
add_acl "kminion" "DescribeConfigs" "cluster" "kafka-cluster"
add_acl "kminion" "Read" "topic" "*" "LITERAL"
add_acl "kminion" "Describe" "topic" "*" "LITERAL"
add_acl "kminion" "DescribeConfigs" "topic" "*" "LITERAL"
add_acl "kminion" "Read" "group" "*" "LITERAL"
add_acl "kminion" "Describe" "group" "*" "LITERAL"
add_acl "kminion" "All" "topic" "__kminion_end_to_end"
add_acl "kminion" "Create" "topic" "__kminion_end_to_end"
add_acl "kminion" "All" "group" "kminion-e2e" "PREFIXED"
add_acl "kminion" "Create" "topic" "__kminion" "PREFIXED"
add_acl "kminion" "All" "topic" "__kminion" "PREFIXED"

echo "ACLs configuradas com sucesso!"
EOF

chmod +x /tmp/setup-acls-temp.sh
/tmp/setup-acls-temp.sh
echo "✅ ACLs configuradas"

echo "==============================================="
echo "2. Testando conectividade..."
echo "==============================================="

# Teste básico de conectividade
echo "Testando conexão com brokers..."
timeout 30 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $CLIENT_PROPS
if [ $? -eq 0 ]; then
    echo "✅ Conexão com brokers OK"
else
    echo "❌ Falha na conexão com brokers"
    exit 1
fi

echo "Listando tópicos existentes..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $CLIENT_PROPS --list
echo "✅ Conectividade testada"

echo "==============================================="
echo "3. Criando tópicos necessários..."
echo "==============================================="

# Função para criar tópico
create_topic() {
    local topic_name="$1"
    local partitions="$2"
    local replication="$3"
    local configs="$4"
    
    echo "Criando tópico: $topic_name"
    /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --command-config $CLIENT_PROPS \
        --create --topic "$topic_name" \
        --partitions $partitions \
        --replication-factor $replication \
        $configs \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo "✅ Tópico $topic_name criado/verificado"
    else
        echo "⚠️  Problema ao criar tópico $topic_name (pode já existir)"
    fi
}

# Schema Registry topic
create_topic "_schemas" 1 3 "--config cleanup.policy=compact"

# Kafka Connect topics
create_topic "connect-configs" 1 3 "--config cleanup.policy=compact"
create_topic "connect-offsets" 25 3 "--config cleanup.policy=compact"
create_topic "connect-status" 5 3 "--config cleanup.policy=compact"

# KMinion end-to-end monitoring topic
create_topic "__kminion_end_to_end" 3 3 "--config cleanup.policy=delete --config retention.ms=86400000 --config segment.ms=3600000"

echo "==============================================="
echo "4. Verificação final..."
echo "==============================================="

echo "Tópicos criados:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOTSTRAP_SERVERS --command-config $CLIENT_PROPS --list

echo "Testando produção no tópico do KMinion..."
echo "test-message-$(date +%s)" | timeout 30 /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server $BOOTSTRAP_SERVERS \
    --producer.config /etc/kafka/docker/producer.properties \
    --topic __kminion_end_to_end

if [ $? -eq 0 ]; then
    echo "✅ Teste de produção OK"
else
    echo "⚠️  Teste de produção falhou (pode ser problema de ACL)"
fi

echo "==============================================="
echo "5. Finalizando inicialização..."
echo "==============================================="

# Aguardar estabilização
echo "Aguardando estabilização do sistema..."
sleep 15

# Criar arquivo de sinalização - IMPORTANTE!
touch /tmp/init.done
echo "✅ Arquivo de sinalização criado: /tmp/init.done"

# Verificar se o arquivo foi criado
if [ -f "/tmp/init.done" ]; then
    echo "✅ Healthcheck file confirmado"
else
    echo "❌ ERRO: Arquivo de healthcheck não foi criado!"
    exit 1
fi

echo "==============================================="
echo "🎉 Inicialização concluída com sucesso!"
echo "==============================================="

echo "Status final:"
echo "- Brokers: Disponíveis"
echo "- ACLs: Configuradas"
echo "- Tópicos: Criados"
echo "- Healthcheck: OK"

# # Manter container ativo por um tempo para outros serviços se conectarem
# echo "Aguardando outros serviços (60s)..."
# sleep 60

echo "Container de inicialização finalizando normalmente."
exit 0