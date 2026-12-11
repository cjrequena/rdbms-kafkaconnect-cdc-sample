#!/bin/sh
# ---------------------------------------------------------------------------------------------------------------------
# Idempotently creates or updates a Kafka Connect connector from a flat JSON config file.
# The connector name is the file name without ".json".
#
#   usage: deploy-connector.sh <config.json> [connect-url]
#   e.g.   ./deploy-connector.sh ../connectors/postgres-cdc-source.json http://localhost:8083
# ---------------------------------------------------------------------------------------------------------------------
set -eu

CONFIG_FILE="${1:?usage: deploy-connector.sh <config.json> [connect-url]}"
CONNECT_URL="${2:-${CONNECT_URL:-http://kafka-connect:8083}}"
NAME="$(basename "$CONFIG_FILE" .json)"

echo "Waiting for Kafka Connect at ${CONNECT_URL} ..."
until curl -fs "${CONNECT_URL}/connectors" > /dev/null; do sleep 3; done

echo "Deploying connector '${NAME}' from ${CONFIG_FILE}"
# PUT /connectors/{name}/config creates the connector or updates it in place
HTTP_CODE=$(curl -s -o /tmp/response.json -w '%{http_code}' -X PUT \
  -H 'Content-Type: application/json' \
  --data @"${CONFIG_FILE}" \
  "${CONNECT_URL}/connectors/${NAME}/config")
cat /tmp/response.json; echo

case "$HTTP_CODE" in
  200|201) echo "Connector '${NAME}' deployed (HTTP ${HTTP_CODE})" ;;
  *) echo "ERROR deploying '${NAME}' (HTTP ${HTTP_CODE})" >&2; exit 1 ;;
esac

# Give the task a moment to start, then show the status (a FAILED task prints its stack trace here)
sleep 5
curl -fs "${CONNECT_URL}/connectors/${NAME}/status"; echo
