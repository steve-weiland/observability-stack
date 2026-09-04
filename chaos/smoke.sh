#!/usr/bin/env bash
# smoke.sh — end-to-end gate over the running stack (make smoke).
#
# Drives real traffic and asserts every signal path the repo claims:
#   1. all compose services running
#   2. events flow: POST /events → ... → Postgres row count grows
#   3. metrics: intake-api's HTTP histogram is in Prometheus
#   4. no alert is firing (a healthy, freshly-driven stack must be quiet)
#   5. poison → raw-events.dlq depth grows (F5 path still inverted)
#   6. traces: a slow-tagged event's trace lands in Tempo (keep-slow
#      policy makes the keep deterministic, unlike the 25% baseline)
#   7. logs: intake-api lines queryable in Loki
#
# Assumes `make up` has already completed. Exits non-zero on first failure.
set -euo pipefail

HOST="${HOST:-http://localhost:8090}"
PROM="${PROM:-http://localhost:9090}"
TEMPO="${TEMPO:-http://localhost:3200}"
LOKI="${LOKI:-http://localhost:3100}"
COMPOSE="${COMPOSE:-docker compose}"

pass=0
check() { pass=$((pass+1)); echo "  ok $pass: $1"; }
fail() { echo "  FAIL: $1" >&2; exit 1; }

# retry <seconds> <description> <command...> — retries every 3s.
retry() {
    local deadline=$(( $(date +%s) + $1 )); local what=$2; shift 2
    until "$@" >/dev/null 2>&1; do
        (( $(date +%s) < deadline )) || fail "$what (timed out)"
        sleep 3
    done
}

echo "smoke: waiting for readiness"
retry 90 "intake-api /healthz"  curl -fsS "$HOST/healthz"
retry 90 "prometheus ready"     curl -fsS "$PROM/-/ready"
retry 90 "tempo ready"          curl -fsS "$TEMPO/ready"
retry 90 "loki ready"           curl -fsS "$LOKI/ready"

# 1 ── everything running
running=$($COMPOSE ps --status running --format '{{.Service}}' | wc -l | tr -d ' ')
[ "$running" -ge 12 ] || fail "only $running/12 services running"
check "all 12 services running"

# 2 ── events flow to Postgres
count_events() { $COMPOSE exec -T postgres psql -U obs -d obs -tAc 'SELECT count(*) FROM events;'; }
before=$(count_events)
for i in 1 2 3 4; do
    curl -fsS -X POST -H 'Content-Type: application/json' \
        -d '{"source":"smoke","payload":{"i":'"$i"'}}' "$HOST/events" | grep -q eventId \
        || fail "POST /events $i not accepted"
done
# One slow-tagged event: the keep-slow tail-sampling policy makes its
# trace a deterministic keep for check 6.
curl -fsS -X POST -H 'Content-Type: application/json' \
    -d '{"source":"smoke","payload":{"slow":true}}' "$HOST/events" | grep -q eventId \
    || fail "slow POST /events not accepted"
persisted() { [ "$(count_events)" -ge $((before + 5)) ]; }
retry 60 "5 events persisted (had $before)" persisted
check "5 events accepted and persisted (rows: $before → $(count_events))"

# 3 ── metrics reached Prometheus (service SDK → collector → scrape)
has_http_metric() {
    curl -fsS "$PROM/api/v1/query" --data-urlencode \
        'query=http_server_request_duration_seconds_count{service_name="intake-api"}' \
        | grep -q '"service_name":"intake-api"'
}
retry 60 "intake-api HTTP histogram in Prometheus" has_http_metric
check "intake-api RED metrics scraped by Prometheus"

# 4 ── nothing firing on a healthy stack (the idle/phantom-page regression)
firing=$(curl -fsS "$PROM/api/v1/query" --data-urlencode 'query=ALERTS{alertstate="firing"}')
echo "$firing" | grep -q '"result":\[\]' || fail "alerts firing on a healthy stack: $firing"
check "no firing alerts"

# 5 ── poison lands on the DLQ, not the void
dlq_depth() { $COMPOSE exec -T rabbitmq rabbitmqctl list_queues name messages 2>/dev/null \
    | awk '$1 == "raw-events.dlq" { print $2 }'; }
dlq_before=$(dlq_depth); dlq_before=${dlq_before:-0}
$COMPOSE exec -T rabbitmq rabbitmqadmin -u guest -p guest publish \
    exchange=amq.default routing_key=raw-events payload='smoke poison {{{' \
    properties='{"content_type":"application/json","message_id":"smoke-poison","delivery_mode":2}' >/dev/null
dlq_grew() { [ "$(dlq_depth)" -gt "$dlq_before" ]; }
retry 30 "poison routed to raw-events.dlq" dlq_grew
check "poison message on raw-events.dlq ($dlq_before → $(dlq_depth))"

# 6 ── the slow event's trace is in Tempo (whole-pipeline tree)
has_trace() {
    curl -fsS "$TEMPO/api/search?tags=service.name%3Dintake-api&limit=1" \
        | grep -q '"traceID"'
}
retry 120 "intake-api trace searchable in Tempo" has_trace
check "trace landed in Tempo"

# 7 ── logs queryable in Loki with the service label Alloy promotes
has_logs() {
    curl -fsS -G "$LOKI/loki/api/v1/query_range" \
        --data-urlencode 'query={service_name="intake-api"}' \
        --data-urlencode 'since=15m' | grep -q '"values":\[\['
}
retry 90 "intake-api logs in Loki" has_logs
check "logs flowing through Alloy → Loki"

echo
echo "SMOKE PASS ($pass checks). Stack left running: make stop / make down."
