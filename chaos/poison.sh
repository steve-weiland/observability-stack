#!/usr/bin/env bash
# poison.sh — F5 chaos.
#
# Publishes a malformed body to raw-events. The enricher fails to
# unmarshal, returns OutcomeNackDrop, and amqpx Nacks with
# requeue=false. Source queue's x-dead-letter-* args route the
# message to raw-events.dlq (V2 PR 4) instead of letting it vanish.
#
# After the run:
#   - raw-events.dlq depth should be 1 (the bad message)
#   - the dashboard "DLQ depth by queue" panel reflects it within
#     one Prometheus scrape interval (~15s)
#   - the messaging.consume.dropped counter for raw-events ticks +1
set -euo pipefail

COMPOSE="${COMPOSE:-docker compose}"

echo "F5: publishing a malformed body to raw-events"
$COMPOSE exec -T rabbitmq rabbitmqadmin \
    -u guest -p guest publish \
    exchange=amq.default \
    routing_key=raw-events \
    payload='this is not json {{{' \
    properties='{"content_type":"application/json","message_id":"poison-1","delivery_mode":2}' \
    > /dev/null

# Give the enricher a tick to consume and nack-drop.
sleep 2

echo
echo "raw-events.dlq depth:"
$COMPOSE exec -T rabbitmq rabbitmqctl list_queues name messages 2>/dev/null \
    | awk '$1 ~ /\.dlq$/ { printf "  %s\t%s\n", $1, $2 }'

echo
echo "Dashboard panel: http://localhost:3030/d/obs-red → 'DLQ depth by queue'"
echo "Prometheus query:"
echo '  curl '"'"'http://localhost:9090/api/v1/query?query=rabbitmq_queue_messages{queue=~".*\\.dlq"}'"'"
