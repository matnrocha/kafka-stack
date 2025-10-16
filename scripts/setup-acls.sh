#!/bin/bash
echo "==========================="
echo "Configurando ACLs do Kafka"
echo "==========================="
CLIENT_PROPS="/etc/kafka/docker/client.properties"
KAFKA_ACLS="/opt/kafka/bin/kafka-acls.sh"

# Esperar brokers ficarem prontos
echo "Aguardando brokers ficarem disponíveis..."
sleep 20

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
# Schema Registry - precisa criar e gerenciar o tópico _schemas
add_acl "schema-registry" "All" "topic" "_schemas"
add_acl "schema-registry" "All" "group" "*"
add_acl "schema-registry" "ClusterAction" "cluster" "kafka-cluster"
add_acl "schema-registry" "Create" "topic" "*"
add_acl "schema-registry" "Read" "topic" "*"
add_acl "schema-registry" "Write" "topic" "*"

echo "Configurando ACLs para Kafka Connect..."
# Kafka Connect - precisa dos tópicos internos
add_acl "connect-user" "All" "topic" "connect-configs"
add_acl "connect-user" "All" "topic" "connect-offsets"
add_acl "connect-user" "All" "topic" "connect-status"
add_acl "connect-user" "All" "group" "connect-cluster"
add_acl "connect-user" "ClusterAction" "cluster" "kafka-cluster"
add_acl "connect-user" "Create" "topic" "*"
add_acl "connect-user" "Read" "topic" "*"
add_acl "connect-user" "Write" "topic" "*"

echo "Configurando ACLs para usuários de aplicação..."
# Usuário produtor
add_acl "producer" "Write" "topic" "*"
add_acl "producer" "ClusterAction" "cluster" "kafka-cluster"

# Usuário consumidor
add_acl "consumer" "Read" "topic" "*"
add_acl "consumer" "Read" "group" "*"

echo "Configurando ACLs para KMinion..."
# KMinion - Monitoramento do Kafka
add_acl "kminion" "Describe" "cluster" "kafka-cluster"
add_acl "kminion" "DescribeConfigs" "cluster" "kafka-cluster"

# === TOPIC PERMISSIONS (para monitoramento geral) ===
add_acl "kminion" "Read" "topic" "*" "LITERAL"
add_acl "kminion" "Describe" "topic" "*" "LITERAL"
add_acl "kminion" "DescribeConfigs" "topic" "*" "LITERAL"

# === GROUP PERMISSIONS (para monitoramento de consumer groups) ===
add_acl "kminion" "Read" "group" "*" "LITERAL"
add_acl "kminion" "Describe" "group" "*" "LITERAL"

# === END-TO-END TEST PERMISSIONS ===
# Tópico de teste do KMinion
add_acl "kminion" "All" "topic" "__kminion_end_to_end"
add_acl "kminion" "Create" "topic" "__kminion_end_to_end"

# Consumer group para end-to-end tests (usando PREFIXED para cobrir grupos gerados dinamicamente)
add_acl "kminion" "All" "group" "kminion-e2e" "PREFIXED"

# === ADDITIONAL PERMISSIONS ===
# Permite criar tópicos temporários se necessário
add_acl "kminion" "Create" "topic" "__kminion" "PREFIXED"
add_acl "kminion" "All" "topic" "__kminion" "PREFIXED"

echo "Verificando ACLs criadas para KMinion..."
echo "ACLs para usuário kminion:"
$KAFKA_ACLS --bootstrap-server broker-1:10092,broker-2:10092,broker-3:10092 \
    --command-config $CLIENT_PROPS \
    --list --principal "User:kminion" || echo "Não foi possível listar ACLs (normal em alguns casos)"

echo "ACLs configuradas com sucesso!"