#!/bin/bash

echo "=== Testando Usuário Producer ==="
# Deve conseguir produzir em tópicos que começam com 'data-'
kafka-console-producer.sh --bootstrap-server localhost:19092 \
    --producer.config client-configs/producer.properties \
    --topic data-events << EOF
{"message": "Test from producer user"}
EOF

echo "=== Testando Usuário Consumer ==="
# Deve conseguir consumir de tópicos que começam com 'data-'
timeout 5 kafka-console-consumer.sh --bootstrap-server localhost:19092 \
    --consumer.config client-configs/consumer.properties \
    --topic data-events \
    --group consumer-group-test \
    --from-beginning

echo "=== Testando Usuário Reader ==="
# Deve conseguir ler apenas tópicos que começam com 'public-'
timeout 5 kafka-console-consumer.sh --bootstrap-server localhost:19092 \
    --consumer.config client-configs/reader.properties \
    --topic public-announcements \
    --group reader-group-test \
    --from-beginning

echo "=== Testando Usuário Writer ==="
# Deve conseguir escrever apenas em tópicos que começam com 'logs-'
kafka-console-producer.sh --bootstrap-server localhost:19092 \
    --producer.config client-configs/writer.properties \
    --topic logs-application << EOF
{"level": "INFO", "message": "Test log from writer user"}
EOF

echo "=== Testando Acesso Negado ==="
echo "Tentando Producer escrever em tópico não autorizado (deve falhar):"
kafka-console-producer.sh --bootstrap-server localhost:19092 \
    --producer.config client-configs/producer.properties \
    --topic logs-application << EOF
{"message": "This should fail"}
EOF

echo "Tentando Reader ler tópico não autorizado (deve falhar):"
timeout 5 kafka-console-consumer.sh --bootstrap-server localhost:19092 \
    --consumer.config client-configs/reader.properties \
    --topic data-events \
    --group reader-group-test \
    --from-beginning