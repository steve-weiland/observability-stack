#!/usr/bin/env bash
# lossy.sh — F4 chaos.
#
# Publishes 10 malformed bodies directly to enriched-events. The persister
# fails to JSON-decode each one and returns OutcomeNackDrop. amqpx then:
#   - nacks with requeue=false; the queue's x-dead-letter-* args (V2 PR 4)
#     route each message to enriched-events.dlq
#   - increments messaging_consume_dropped_total{messaging_destination_name="enriched-events"}
#
# The dashboard's "Messaging consume drops/sec" panel reflects the spike
# within one scrape interval. That's the F4 inversion of V1's
# "drops are unanswerable from the dashboard."
set -euo pipefail

COMPOSE="${COMPOSE:-docker compose}"
N="${N:-10}"

echo "F4: publishing $N malformed bodies to enriched-events"
for i in $(seq 1 "$N"); do
    $COMPOSE exec -T rabbitmq rabbitmqadmin \
        -u guest -p guest publish \
        exchange=amq.default \
        routing_key=enriched-events \
        payload="not-json #$i" \
        properties='{"content_type":"application/json","delivery_mode":2}' \
        > /dev/null
done

echo
echo "Watch the dashboard panel:"
echo "  http://localhost:3030 → Observability Stack — RED + Drops"
echo "  → 'Messaging consume drops/sec by queue' should spike on enriched-events"
echo
echo "Or query Prometheus directly:"
echo "  curl 'http://localhost:9090/api/v1/query?query=messaging_consume_dropped_total'"
echo
echo "The 10 messages land on enriched-events.dlq — 'make dlq-counts' to see,"
echo "'make purge-dlq-enriched' to clean up before the next run."
