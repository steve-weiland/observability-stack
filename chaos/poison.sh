#!/usr/bin/env bash
# poison.sh — F5: publish a malformed body to raw-events.
#
# The enricher fails to unmarshal, nacks with requeue=false on first
# delivery (V1 doesn't track redelivered carefully). Message vanishes
# silently. There's no DLQ in V1 — that's the V2 fix.
set -euo pipefail

COMPOSE="${COMPOSE:-docker compose}"

echo "F5: publishing a malformed body to raw-events"
$COMPOSE exec rabbitmq rabbitmqadmin \
    -u guest -p guest publish \
    exchange=amq.default \
    routing_key=raw-events \
    payload='this is not json {{{' \
    properties='{"content_type":"application/json","message_id":"poison-1","delivery_mode":2}'

echo
echo "Watch enricher logs:"
echo "  $COMPOSE logs --tail=20 enricher"
echo
echo "(Message is dropped silently. No DLQ in V1.)"
