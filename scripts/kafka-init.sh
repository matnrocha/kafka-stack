#!/usr/bin/env sh
set -euo pipefail

BOOT="broker-1:10092"  # note a porta SASL_PLAINTEXT
MAX_WAIT=120
SLEEP=3
ELAPSED=0

echo ">> kafka-init: esperando broker disponível em ${BOOT}..."
until kafka-topics --bootstrap-server "${BOOT}" --list >/dev/null 2>&1 || [ "${ELAPSED}" -ge "${MAX_WAIT}" ]; do
  sleep "${SLEEP}"
  ELAPSED=$((ELAPSED + SLEEP))
  echo "  esperando... ${ELAPSED}s"
done

if [ "${ELAPSED}" -ge "${MAX_WAIT}" ]; then
  echo "Timeout esperando broker. Saindo com erro."
  exit 1
fi

echo ">> criando ACLs básicas para connect-user..."

kafka-acls --bootstrap-server "${BOOT}" \
  --add --allow-principal User:connect-user --operation All --topic '*' || true

kafka-acls --bootstrap-server "${BOOT}" \
  --add --allow-principal User:connect-user --operation All --group '*' || true

echo ">> kafka-init: pronto."
