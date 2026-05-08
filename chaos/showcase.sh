#!/usr/bin/env bash
# showcase.sh — drive enough traffic that every dashboard panel does
# something interesting on demand (V3 PR 11 / Q31).
#
# Default 5 min run. Override DURATION_S=1800 for a 30 min demo.
#
# Patterns interleaved as background subshells, all started together
# and reaped on exit:
#
#   * 3 events/sec steady normal traffic              (RED panels populate,
#                                                      error budget panel
#                                                      stays at zero)
#   * ~5% of normals tagged "slow" via payload.slow:  (HTTP p95 panel
#     enricher forwards X-Latency-MS=600 to            spikes; slow traces
#     enrichment-api                                   kept by keep-slow tail
#                                                      sampling so exemplar
#                                                      dots resolve)
#   * 1 poison message every 30s on raw-events        (DLQ depth +
#                                                      drops/sec panels)
#   * 1 burst of 50 events at the 2 min mark          (queue depth panel)
#
# Cleanup on Ctrl+C / EXIT: kills all background subshells. No service
# rebuild required.

set -euo pipefail

DURATION_S="${DURATION_S:-300}"
HOST="${HOST:-http://localhost:8090}"
COMPOSE="${COMPOSE:-docker compose}"
SLOW_RATE="${SLOW_RATE:-20}"   # 1 in N events tagged slow (default 20 → 5%)

PIDS=()
cleanup() {
    echo
    echo "showcase: stopping (${#PIDS[@]} background jobs)"
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

# 1. Steady stream + opportunistic slow tagging --------------------------
(
    i=0
    while true; do
        i=$((i+1))
        if (( i % SLOW_RATE == 0 )); then
            payload='{"source":"showcase","payload":{"i":'"$i"',"slow":true}}'
        else
            payload='{"source":"showcase","payload":{"i":'"$i"'}}'
        fi
        curl -fsS -X POST -H 'Content-Type: application/json' \
            -d "$payload" "$HOST/events" > /dev/null 2>&1 || true
        sleep 0.33
    done
) &
PIDS+=($!)

# 2. Periodic poison message ---------------------------------------------
(
    while true; do
        sleep 30
        $COMPOSE exec -T rabbitmq rabbitmqadmin \
            -u guest -p guest publish \
            exchange=amq.default \
            routing_key=raw-events \
            payload="not-json-$(date +%s)" \
            properties='{"content_type":"application/json","delivery_mode":2}' \
            > /dev/null 2>&1 || true
    done
) &
PIDS+=($!)

# 3. Single burst at the 2 min mark --------------------------------------
(
    sleep 120
    echo "showcase: 2 min mark — bursting 50 events"
    for i in $(seq 1 50); do
        curl -fsS -X POST -H 'Content-Type: application/json' \
            -d "{\"source\":\"showcase-burst\",\"payload\":{\"i\":$i}}" \
            "$HOST/events" > /dev/null 2>&1 || true
    done
) &
PIDS+=($!)

# Headline ---------------------------------------------------------------
cat <<EOF
showcase running for ${DURATION_S}s
   baseline      ~3 events/sec
   slow tagged   ~$((100 / SLOW_RATE))% (every ${SLOW_RATE}th event, payload.slow=true)
   poison        every 30s on raw-events
   burst         50 events at 120s
   host          $HOST

watch the panels:
   http://localhost:3030/d/obs-red    RED + drops + DLQ + budget + firing-alerts
   http://localhost:3030/d/obs-use    RabbitMQ + Postgres + Host U/S/E

Ctrl+C to stop early; otherwise auto-stop in ${DURATION_S}s.
EOF

sleep "$DURATION_S"
