#!/usr/bin/env bash
# lossy.sh — F4: simulate "events being dropped silently."
#
# Publishes 50 events at intake-api, then drops every 10th message off
# `enriched-events` by purging it after a short delay. The persister
# never sees those messages → the `events` table count is short → no
# metric exists in V1 to alert on it. That's the F4 chaos artifact.
#
# In V2 a `events_dropped_total` Prometheus counter exposes the loss.
set -euo pipefail

HOST="${1:-http://localhost:8090}"
COMPOSE="${COMPOSE:-docker compose}"

echo "F4: posting 50 events to $HOST/events"
for i in $(seq 1 50); do
    payload=$(printf '{"source":"chaos-f4","payload":{"i":%d}}' "$i")
    curl -fsS -X POST -H 'Content-Type: application/json' -d "$payload" "$HOST/events" > /dev/null
done

echo "F4: sleeping 3s then purging every 10th message off enriched-events"
sleep 3
$COMPOSE exec rabbitmq sh -c '
    for i in 1 2 3 4 5; do
        rabbitmqctl purge_queue enriched-events >/dev/null
        sleep 1
    done
'

echo
echo "F4: now compare:"
echo "  POSTed:     50"
echo "  Persisted:  $($COMPOSE exec -T postgres psql -U obs -d obs -tAc 'SELECT count(*) FROM events;')"
echo
echo "(In V1 there is no panel that reports the loss. That's the bug.)"
