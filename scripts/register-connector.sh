#!/bin/sh
# Registers (or updates) the Debezium connector. PUT is idempotent,
# so running this twice is safe.
set -eu

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
NAME="ledger-cdc"
CONFIG="/connectors/${NAME}.json"

echo "Waiting for Kafka Connect at ${CONNECT_URL} ..."
until curl -sf "${CONNECT_URL}/connectors" >/dev/null; do
  sleep 3
done

echo "Registering connector ${NAME} ..."
curl --fail-with-body -s -X PUT \
  -H "Content-Type: application/json" \
  --data @"${CONFIG}" \
  "${CONNECT_URL}/connectors/${NAME}/config"
echo
echo "Done."