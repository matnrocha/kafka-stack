#!/bin/bash
# Script para registrar o schema do GitHub PR no Schema Registry
# Execute este script antes de iniciar o Kafka Connect

SCHEMA_REGISTRY_URL="http://localhost:8081"
TOPIC_NAME="github-prs-test"
SUBJECT="${TOPIC_NAME}-value"

# Schema Avro para o GitHub PR - CORRIGIDO com os tipos que funcionaram
SCHEMA='{
  "type": "record",
  "name": "GitHubPR",
  "namespace": "com.example.github",
  "fields": [
    {"name": "id", "type": ["null", "long"], "default": null},
    {"name": "number", "type": "int"},
    {"name": "title", "type": "string"},
    {"name": "repositoryName", "type": "string"},
    {"name": "repositoryOwner", "type": "string"},
    {"name": "state", "type": "string"},
    {"name": "merged", "type": "boolean"},
    {"name": "labels", "type": ["null", {"type": "array", "items": "string"}], "default": null},
    {"name": "createdAt", "type": "string"},
    {"name": "updatedAt", "type": "string"},
    {"name": "mergedAt", "type": ["null", "string"], "default": null},
    {"name": "author", "type": "string"},
    {"name": "url", "type": "string"}
  ]
}'

echo "=== Registrando Schema no Schema Registry ==="
echo "Schema Registry URL: $SCHEMA_REGISTRY_URL"
echo "Topic: $TOPIC_NAME"
echo "Subject: $SUBJECT"
echo ""

# Verificar se Schema Registry está disponível
echo "Verificando se Schema Registry está disponível..."
if ! curl -s -f "$SCHEMA_REGISTRY_URL/subjects" > /dev/null; then
    echo "✗ Schema Registry não está disponível em $SCHEMA_REGISTRY_URL"
    echo "Certifique-se de que o Schema Registry está rodando."
    exit 1
fi
echo "✓ Schema Registry disponível"

# IMPORTANTE: Deletar schema existente se houver conflito
echo ""
echo "Verificando se há schema existente..."
EXISTING=$(curl -s -o /dev/null -w "%{http_code}" "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT/versions/latest")
if [ "$EXISTING" -eq 200 ]; then
    echo "⚠️ Schema existente encontrado. Deletando para evitar conflitos..."
    curl -X DELETE "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT" > /dev/null 2>&1
    curl -X DELETE "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT?permanent=true" > /dev/null 2>&1
    echo "✓ Schema anterior removido"
fi

# Registrar o schema
echo ""
echo "Registrando novo schema..."
RESPONSE=$(curl -s -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "{\"schema\":\"$(echo $SCHEMA | sed 's/"/\\"/g')\"}" \
    "${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}/versions")

echo "Response: $RESPONSE"

if echo "$RESPONSE" | grep -q '"id"'; then
    SCHEMA_ID=$(echo "$RESPONSE" | grep -o '"id":[0-9]*' | cut -d':' -f2)
    echo ""
    echo "✓ Schema registrado com sucesso!"
    echo "  - Subject: $SUBJECT"
    echo "  - Schema ID: $SCHEMA_ID"
    
    # Verificar o schema registrado
    echo ""
    echo "=== Verificando Schema Registrado ==="
    curl -s "${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}/versions/latest" | jq '.'
    
    echo ""
    echo "✅ Schema pronto para uso!"
    echo "Agora você pode iniciar o Kafka Connect que ele usará este schema registrado."
else
    echo ""
    echo "✗ Erro ao registrar schema: $RESPONSE"
    
    # Tentar mostrar o erro específico
    if echo "$RESPONSE" | grep -q "already exists"; then
        echo ""
        echo "O schema já existe. Verificando versão atual..."
        curl -s "${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}/versions/latest" | jq '.'
        echo ""
        echo "⚠️ Use a opção de delete acima ou mude o nome do tópico."
    fi
    exit 1
fi

echo ""
echo "=== Comandos úteis ==="
echo "Listar todos os subjects:"
echo "curl -s ${SCHEMA_REGISTRY_URL}/subjects | jq '.'"
echo ""
echo "Verificar versões do subject:"
echo "curl -s ${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}/versions | jq '.'"
echo ""
echo "Deletar subject (se necessário):"
echo "curl -X DELETE ${SCHEMA_REGISTRY_URL}/subjects/${SUBJECT}?permanent=true"