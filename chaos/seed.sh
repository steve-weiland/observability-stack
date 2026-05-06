#!/usr/bin/env bash
# seed.sh — POST N events at ~1 req/s (Q15).
# Usage: ./chaos/seed.sh [count] [host]
set -euo pipefail

COUNT="${1:-30}"
HOST="${2:-http://localhost:8080}"

echo "seeding $COUNT events to $HOST/events at 1 req/s"
for i in $(seq 1 "$COUNT"); do
    payload=$(printf '{"source":"seed","payload":{"i":%d,"ts":"%s"}}' "$i" "$(date -u +%FT%TZ)")
    resp=$(curl -fsS -X POST -H 'Content-Type: application/json' -d "$payload" "$HOST/events")
    echo "$i: $resp"
    sleep 1
done
echo "done."
