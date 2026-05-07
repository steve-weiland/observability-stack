# Runbook — Observability Stack

One runbook, scoped to the highest-blast-radius alert in V2 (the
burn-rate page). Slow-burn ticket has the same first three diagnostic
steps; mitigation lines diverge.

---

## SLO

> 99% of `POST /events` requests return 2xx in ≤500 ms,
> measured over a rolling 28-day window.

Error budget = 1% of 28d ≈ **6h 43m** of allowable failure time per
window. The Grafana panel "Error budget burned (28d)" reads the
`slo:intake_budget_burn_pct:28d` recording rule and turns yellow at
50% / red at 100%.

---

## Burn-rate page (`IntakeBurnRatePage`)

Severity: **page**. Expected human response time: **<5 min**.

### What fired

The 1h **and** 5m windows of `slo:intake_error_ratio` are both above
14.4×. At that burn we'd exhaust the 28d budget in **<2 days**. The
two-window AND filters single-blip noise; the alert is real if it's
held for the configured `for: 2m`.

### First three checks (in order)

Open `http://localhost:3030/d/obs-red` ("Observability Stack — RED +
Drops") and read the panels top-to-bottom:

1. **HTTP request rate by service** — is `intake-api` still receiving
   traffic? A drop to zero usually means upstream load-balancer
   trouble or a deploy gone sideways, not an SLO problem (zero
   denominator → 0 ratio → alert won't actually fire, but worth ruling
   out).
2. **HTTP error % by service (5xx)** — are 5xx responses spiking on
   `intake-api`? If yes, jump to §Cause A. If no, jump to §Cause B
   (latency violation, not error rate).
3. **HTTP p95 latency by service** — is intake-api's p95 above 500 ms?
   If yes, the SLO violation is the latency leg, not the status-code
   leg. Cause B applies.

### Likely root causes (V2)

| # | Cause | Signal |
|---|---|---|
| **A** | RabbitMQ unhealthy or in flow-control. `intake-api`'s `POST /events` blocks on `amqpx.Publish`'s ack from RabbitMQ; if the broker is slow, the HTTP handler latency blows out (Cause B) and may also 5xx after the 5s publish-context timeout (Cause A). | RabbitMQ panel "Source queue depth" climbing; `rabbitmq_queue_messages_persistent` rising; mgmt UI at `:15672` shows flow=true. |
| **B** | Postgres degraded. Persister can't drain `enriched-events`, queue grows, RabbitMQ flow-controls publishers, intake-api's publish slows. | "Source queue depth" climbing on `enriched-events`; persister's `db.exec` span p95 is high in Tempo; `pg_stat_activity` shows long queries. |
| **C** | OTel collector stalled / pipeline backed up. Doesn't directly cause SLO violations but can mask them. Verify the alert is real before mitigating. | `tempo_distributor_spans_received_total` flat; collector `debug` exporter quiet; collector container memory pressure. |

### Mitigation

Cause A (RabbitMQ):
- `docker compose restart rabbitmq`. Acceptable in V2 (durable queues +
  manual ack mean no message loss).
- If repeated: check `docker compose logs rabbitmq` for memory or disk
  alarms; increase resource limits.

Cause B (Postgres):
- Grab the slow query: `docker compose exec postgres psql -U obs -d obs
  -c "SELECT pid, query_start, state, query FROM pg_stat_activity WHERE
  state != 'idle';"`
- If a single rogue query is blocking, `pg_terminate_backend(pid)` it.
- If the persister itself is the source (idempotent INSERTs piling up),
  this is genuine load — scale the consumer or reduce intake rate.

### Rollback

If the alert started immediately after a deploy:

```bash
git log --oneline main           # find the prior good commit
docker compose down              # stop everything
git checkout <prior-sha>         # roll back code
docker compose up -d --build     # rebuild and restart
```

After mitigation, **do not silence the alert.** Wait 15 min for the
short window (5m) to clear, then 1 h for the long window (1h) to
confirm the burn rate has dropped below 14.4×. The page will
auto-resolve.

### Post-incident

Within 48h: write a 1-pager covering the bug, the fix, what the runbook
got right, and what it got wrong. Update this file. The next person on
call should not learn what you learned the hard way.

---

## Burn-rate ticket (`IntakeBurnRateTicket`)

Severity: **ticket**. Expected response: **same business day**.

Same diagnostic flow as the page (steps 1-3 above). The difference is
the burn rate is slower (6× over 6h+30m vs. 14.4× over 1h+5m), so
there's time to investigate without paging anyone. Prioritise:

1. Check whether the slow burn correlates with a recent deploy or
   config change (`git log` since the alert started).
2. If yes, prepare a follow-up fix; the burn at 6× still has ~5 days
   of budget headroom.
3. If no, file a ticket and observe for another window — many slow
   burns are infrastructure noise that self-resolves.
