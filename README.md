# Observability Stack — Event-Driven Pipeline

A four-service Go event pipeline (HTTP intake → RabbitMQ → enrichment
consumer → RabbitMQ → persister → Postgres) instrumented with
**OpenTelemetry traces + metrics + structured logs**, fronted by a
Grafana dashboard with **RED panels, an SLO error-budget stat, and a
firing-alerts banner**, and backed by a multi-window multi-burn-rate
Prometheus alert rule and a runbook.

The portfolio asset is the V1 → V2 → V3 diff: V1 was deliberately
under-instrumented so V2 had concrete pain to point at; V3 stretches
the stack toward production-realistic observability (log aggregation,
exemplars, USE metrics). Every V1 chaos test inverts at V2. V3 layers
on top without changing the V2 service surface. The history is in
the git log as **11 PR-shaped commits** (7 V2 + 4 V3).

| | |
|--|--|
| **Spec** | [`spec.md`](./spec.md) — RFC-2119 V1 + V2 + V3 requirements |
| **Runbook** | [`RUNBOOK.md`](./RUNBOOK.md) — burn-rate page + ticket |
| **Status** | `v3.1.0`. F1–F5 chaos artifacts inverted. SLO defined, alerts wired (zero-traffic-safe), dashboards provisioned (RED + USE). Logs aggregated in Loki with trace deep-link. Exemplars wired. Showcase traffic driver. Test gates: `make test` (promtool rules + go test) and `make smoke` (7-check end-to-end). |
| **Stack** | Go 1.25 · RabbitMQ 3.13 · Postgres 16 · OpenTelemetry SDK + Collector 0.151 · Tempo 2.10 · Prometheus 3.11 · Loki 3.7 · Grafana Alloy v1.16 · Grafana 13.0 · `docker compose` |

---

## V2 in 30 seconds

```
                                                       ┌────────────────────┐
   POST /events                                        │ otel collector     │
   ─────────────▶ intake-api ──┐                       │  traces  pipeline: │
                               │                       │   tail_sampling →  │
                          [raw-events]  ──▶ enricher ──┼─▶ Tempo            │
                                                       │  metrics pipeline: │
                          [enriched-events] ──▶ persister ─▶ Postgres       │
                                                       │   prometheus exp.  │
                                                       │     :8889          │
   *.dlq: poison messages preserved                    └────────┬───────────┘
                                                                ▼
                                                     ┌──────────────────────┐
                                                     │ Prometheus :9090     │
                                                     │  rules.yml: SLO +    │
                                                     │  burn-rate alerts    │
                                                     └────────┬─────────────┘
                                                              ▼
                                                       Grafana :3030
                                                       (RED + budget +
                                                       firing-alerts banner)
```

- **Trace propagation** — every span across HTTP and AMQP is one
  connected tree per request. `traceparent` rides on AMQP headers via
  a tiny `AmqpHeaderCarrier` adapter; `otelsql` adds the INSERT child
  span. Tempo can render the entire pipeline as one trace.
- **Metrics** — `otelhttp` middleware emits HTTP RED histograms;
  `amqpx.Consume` emits a `messaging.consume.duration` histogram tagged
  by `outcome` (`ack` / `nack_requeue` / `nack_drop`) and increments
  `messaging.consume.dropped` on terminal nacks. Pushed via OTLP/gRPC
  to the collector, exposed to Prometheus on `:8889`.
- **DLQs** — `raw-events.dlq` and `enriched-events.dlq`. RabbitMQ
  routes any `Nack(requeue=false)` to the matching DLQ via
  `x-dead-letter-*` queue args. The DLQ depth panel reads RabbitMQ's
  built-in `rabbitmq_prometheus` plugin on `:15692/metrics/per-object`.
- **Tail sampling** — collector keeps all error traces + all traces
  >500 ms + 25% of everything else. Services keep head-sampling at
  `AlwaysOn`; the collector decides what reaches Tempo.
- **Structured logs** — `log/slog` JSON to stdout. Each record carries
  `service.name`, `service.version`, and (when emitted with a span
  context) `trace_id` + `span_id`. Same trace ID Tempo holds; same
  trace ID is searchable in the JSON via `jq`.
- **SLO + alerts** — 99% of `POST /events` return 2xx within 500 ms
  over a rolling 28-day window. Multi-window multi-burn-rate alerts
  per the SRE workbook (page on `1h × 14.4` AND `5m × 14.4`; ticket
  on `6h × 6` AND `30m × 6`). [`RUNBOOK.md`](./RUNBOOK.md) covers what
  to do when the page fires.

## V3 in 30 seconds

V3 stretches without changing the service surface — same four Go
binaries, four new dashboard surfaces and one demo aid:

- **Log aggregation** *(PR 8)* — Grafana Alloy discovers Docker
  containers, parses our `slog` JSON (level + service.name as labels;
  trace_id/span_id as structured metadata), and ships to a single-binary
  Loki. Tempo's "Trace to logs" deep-link on a span jumps to the
  matching Loki query. New Logs panel on the RED dashboard.
- **Exemplars** *(PR 9)* — OTel-Go records a `trace_id` exemplar on
  every histogram bucket. Collector's prometheus exporter emits
  OpenMetrics so they survive the OTLP→Prom conversion. Dots on the
  HTTP p95 + messaging p95 panels click through to the trace. The
  tail-sampling baseline was raised 5% → 25% to make fast-bucket
  click-through reliable; errors and slow traces still always kept.
- **USE metrics + Resources dashboard** *(PR 10)* — collector adds a
  `postgresqlreceiver` and `host_metrics` receiver feeding the existing
  metrics pipeline. New `Resources — USE` dashboard (uid `obs-use`)
  with three rows of U/S/E for RabbitMQ, Postgres, and the host.
  Top-bar links cross-jump between RED and USE.
- **Showcase traffic driver** *(PR 11)* — `make showcase` runs 5 min
  of steady (3 r/s) + slow (5%) + poison (every 30 s) + burst
  (50 events at 2 min) traffic. `payload.slow:true` propagates as
  `X-Latency-MS: 600` from enricher → enrichment-api so slow
  traces hit the `keep-slow` tail-sampling policy. Per-event INFO
  logs keep Loki Live tail useful.

## Run it

```bash
make up             # docker compose up -d --build (12 services)
make seed           # POST 30 events at 1 req/s
make poison         # F5: route 1 bad message to raw-events.dlq
make lossy          # F4: 10 nack-drops on enriched-events
make showcase       # V3: 5 min demo run — every panel does something
make showcase-long  # V3: 30 min variant
make psql-count     # SELECT count(*) FROM events
make test           # the test gate: promtool rules tests + go test
make smoke          # end-to-end gate: events → Postgres, Tempo, Prometheus, Loki, DLQ
make stop           # stop the stack, keep volumes (metric history survives)
make down           # tear it all down, volumes included
```

`make showcase` is the canonical demo entry point: ~3 events/sec
baseline + 5% tagged slow (forces tail-sampling keeps + visible p95
spikes + exemplar dots that resolve) + 1 poison every 30 s (DLQ +
drops panels move) + 1 burst of 50 events at the 2 min mark (queue
depth panel). Override `DURATION_S=1800` for a 30 min variant or just
use `make showcase-long`.

Generate live traffic by hand in a loop while you watch the dashboard:

```bash
while true; do
  curl -fsS -X POST -H 'Content-Type: application/json' \
    -d '{"source":"loop","payload":{"t":'"$(date +%s)"'}}' \
    http://localhost:8090/events > /dev/null
  sleep 1
done
```

## Where to look

| URL | What's there |
|---|---|
| http://localhost:3030/d/obs-red | **Grafana RED dashboard** — firing-alerts banner (top), RED panels per service, consume duration + drops by queue, DLQ depth, source queue depth, error-budget burned (28d). Anonymous Admin gets you the dashboard; sign in at `/login` as `admin` / `admin` to use Query History or save starred queries (identity-bound features). |
| http://localhost:3030/d/obs-use | **Grafana USE dashboard** *(V3 PR 10)* — RabbitMQ + Postgres + Host U/S/E (Utilization / Saturation / Errors). Cross-link button at the top of the RED dashboard goes here and back. Host panels read the Linux VM under Docker Desktop, not the macOS host — relative trends only. |
| http://localhost:3030/explore | **Tempo Search** — pick datasource Tempo → Search tab → Service Name dropdown → click any trace. **Use Search/TraceQL, not Drilldown** (Drilldown needs Tempo's metrics-generator, which V2 deliberately doesn't enable). TraceQL filter: `{ resource.service.name = "intake-api" }` |
| http://localhost:9090/alerts | **Prometheus alerts page** — authoritative list of every rule, state (`inactive`/`pending`/`firing`), and how long. With no Alertmanager configured, this is the canonical "did anything fire?" view |
| http://localhost:9090/targets | Prometheus scrape-target health — both `otel-collector:8889` and `rabbitmq:15692` should read `up` |
| http://localhost:9090/graph | Ad-hoc PromQL — `slo:intake_error_ratio:5m`, `messaging_consume_dropped_total`, etc. |
| http://localhost:3030/explore | **Loki Logs** *(V3 PR 8)* — pick datasource Loki → query like `{level="ERROR"}` or `{service_name="enricher"} \|= "trace_id-substring"`. Trace IDs are clickable: deep-link straight to Tempo. |
| http://localhost:15672 | RabbitMQ management UI (guest/guest) — queue depths, consumers, flow-control state |
| `psql -h localhost -p 6432 -U obs obs` | Postgres direct |

### Watching the trace tree

After `make seed`:

1. Grafana → Explore → Tempo → Search.
2. Service Name = `intake-api` → Run query (the dropdown takes ~1 min
   after first traffic to populate Tempo's tag index — skip the filter
   and run with no service if it's empty).
3. Click any returned trace.
4. You should see ~9 spans across all 4 services, including a
   `sql.conn.exec` child of the persister's consumer span.

If tail sampling has dropped your specific request (~75% of normal
ones don't reach Tempo by design), send a slow one to force a keep:

```bash
LATENCY_MS=600 docker compose up -d --build enrichment-api
make seed
# restore
docker compose up -d --build enrichment-api
```

### When something fires

If the firing-alerts banner is non-zero or you see Prometheus
`/alerts` showing red, jump straight to [`RUNBOOK.md`](./RUNBOOK.md).
Three diagnostic checks → three plausible root causes → mitigation
+ rollback steps.

## Host port matrix

| Service | Port | Notes |
|---|---|---|
| `intake-api` | `:8090` | container `:8080`; host `8080` was squatted |
| `enrichment-api` | `:8081` | |
| RabbitMQ AMQP | `:5672` | mgmt UI `:15672`, Prom plugin `:15692` |
| Postgres | `:6432` | container `:5432`; host `5432` was squatted |
| OTel collector | `:4317` | OTLP/gRPC; Prom scrape `:8889` |
| Tempo | `:3200` | HTTP query API |
| Prometheus | `:9090` | |
| Loki | `:3100` | *(V3 PR 8)* HTTP query API; Grafana datasource hits container DNS |
| Grafana | `:3030` | container `:3000`; host `3000` was squatted |

## V1 → V3 chaos table

The chaos scripts under `chaos/` are the regression suite. Each
versioned PR was "done" when its row's outcome held AND no prior
PR's row regressed.

| # | V1 (deliberate bug) | V2 fix | How to verify today |
|---|---|---|---|
| F1 | Trace tree fragments at every queue boundary — 3 orphaned trees per request | `traceparent` inject/extract on AMQP via `AmqpHeaderCarrier` (PR 1) | `make seed` → Tempo Search → any trace → 4 services in one tree |
| F2 | Latency spike unfindable | Falls out of F1 + F3 — per-hop durations visible in the connected trace | `LATENCY_MS=600 make rebuild`; trace shows the 600 ms span on `enrichment-api` |
| F3 | INSERT invisible inside the persister consumer span | `otelsql.Open("pgx", …)` (PR 2) | Trace contains `sql.conn.exec` CLIENT span as a child of `amqp.consume enriched-events` |
| F4 | Drop rate unanswerable from any panel | OTel metrics SDK + collector Prom exporter + RED dashboard (PR 3) | `make lossy`; "Messaging consume drops/sec" panel spikes within 1 scrape |
| F5 | Poison message vanishes | Per-source DLQs via `x-dead-letter-*` (PR 4) + DLQ-depth panel | `make poison`; "DLQ depth" panel shows `raw-events.dlq=1` |
| — | (new) Logs not searchable by trace | `log/slog` JSON + `traceContextHandler` injecting `trace_id`/`span_id` (PR 5) | `docker compose logs persister \| jq 'select(.trace_id)'` |
| — | (new) Trace volume unbounded | `tail_sampling` keeps errors + slow + 25% (PR 6, baseline raised in PR 9) | After a 20-event burst, Tempo holds ~5 traces; error/slow paths always preserved |
| — | (new) No SLO | 99%/500ms/28d + multi-window multi-burn-rate alerts + RUNBOOK (PR 7) | `slo:intake_budget_burn_pct:28d` recorded; firing-alerts banner reads `ALERTS{alertstate="firing"}` |
| — | (V3 new) Logs not aggregated | Loki + Alloy + Tempo→Logs deep-link (PR 8) | Click any span in Tempo → "Logs for this span" → Loki query for that trace_id |
| — | (V3 new) p95 panel not actionable — slow trace ID unknown | OTel exemplars + Prom exemplar storage + Grafana exemplarTraceIdDestinations (PR 9) | Click a dot on the p95 panel → opens the matching trace in Tempo |
| — | (V3 new) Broker / DB / host health blind | OTel `postgresqlreceiver` + `host_metrics` receiver + Resources USE dashboard (PR 10) | RabbitMQ + Postgres + host U/S/E panels; cross-link from RED |
| — | (V3 new) Demo flow needs orchestration | `make showcase` script with steady + slow + poison + burst patterns (PR 11) | Every dashboard panel does something within ~2 min; per-event INFO logs make Loki Live useful |

The diff between `git tag v1.0.0`, `git tag v2.0.0`, and `git tag v3.0.0`
is the portfolio artifact — three readable layers, eleven PR-shaped
commits between them.

## Project layout

```
observability-stack/
├── spec.md, RUNBOOK.md, README.md, Makefile, docker-compose.yml, Dockerfile
├── go.mod / go.sum
├── cmd/
│   ├── intake-api/                 HTTP producer
│   ├── enrichment-api/             HTTP enrichment service (LATENCY_MS knob for F2)
│   ├── enricher/                   raw-events → HTTP → enriched-events
│   └── persister/                  enriched-events → Postgres INSERT
├── internal/
│   ├── event/                      shared Event + Enrichment structs
│   ├── otelinit/                   OTel SDK bootstrap — TracerProvider + MeterProvider over OTLP/gRPC
│   ├── logsx/                      slog JSON handler that injects trace_id/span_id from span context
│   ├── amqpx/                      AMQP wrapper — Connect/Declare (with DLX args)/Publish (Inject)/Consume (Extract + outcome metrics)
│   └── pgstore/                    otelsql.Open for "pgx" + InsertEvent
├── deploy/
│   ├── otel-collector.yaml         OTLP+postgresql+host_metrics → tail_sampling+batch → Tempo / Prometheus exporter on :8889
│   ├── tempo.yaml                  single-binary, local disk
│   ├── prometheus.yml              scrape collector :8889 + rabbitmq :15692; rule_files; exemplar-storage
│   ├── prometheus-rules.yml        SLO recording rules + multi-window multi-burn-rate alerts
│   ├── loki.yaml                   V3: single-binary Loki, fs store, structured-metadata enabled
│   ├── alloy.alloy                 V3: docker discovery + JSON parse + Loki write
│   └── grafana/provisioning/
│       ├── datasources/            Tempo + Prometheus + Loki (V3)
│       └── dashboards/             dashboard.yaml + red.json (10 panels) + use.json (V3, 12 panels: 3 rows + 9 timeseries)
├── migrations/001_events.sql
└── chaos/
    ├── seed.sh                     30 events at 1 req/s
    ├── lossy.sh                    F4 — 10 malformed bodies on enriched-events
    ├── poison.sh                   F5 — 1 malformed body on raw-events
    └── showcase.sh                 V3 — 5 min demo run; steady + slow + poison + burst
```

## Why these decisions

**RabbitMQ over Kafka.** Single docker image, mgmt UI gives
queue-depth eyeballing for free, AMQP propagation is mechanically
identical to Kafka headers. The propagation lesson is the same either
way.

**Tempo over Jaeger.** Single docker image, native Grafana
datasource, OTLP-in. Jaeger adds a second UI with no new lesson.

**`database/sql` + `pgx/stdlib` + `otelsql`, not native `pgx`.**
`otelsql` wraps a `database/sql` driver — replacing `sql.Open` with
`otelsql.Open` is the entire F3 fix in one line.

**Hardcoded omission, not feature flags.** The V1 commits don't
contain dormant inject/extract code behind a flag. The V2 PRs *add*
the code; the diff is what you read for the portfolio story.

**No dashboards in V1, full dashboard in V2.** Reinforces F4's
"unanswerable from the dashboard" point. The V2 dashboard isn't a
retrofit — it was added precisely when the metrics underneath existed.

**Structured logs in stdout, not Loki.** Trace correlation works
without Loki: copy the `trace_id` from a JSON log line into Tempo and
the trace renders. Loki would let Grafana render the logs itself,
but that's a Grafana-stack-specific aggregation layer; OBS-140-143
explicitly stops at correlation, not aggregation.

**Alertmanager deliberately not configured.** Spec OBS-162 mandates
the alert *rules*, OBS-163 mandates the *runbook*. Routing
(Slack/email/pager) is a deployment concern, intentionally V3-onward.
For V2, the firing-alerts banner + Prometheus `/alerts` page are the
canonical surfaces.

**Exemplars × tail sampling — the 25% baseline (V3 PR 9).** The two
features observe traces at different stages of the pipeline and
don't naturally cooperate:

- The OTel-Go SDK records an exemplar's `trace_id` on every histogram
  bucket increment, regardless of what tail sampling will later
  decide.
- The collector's tail sampler, running on a separate path, drops
  traces by policy.

If the baseline keep-rate is 5%, ~95% of fast-bucket exemplars in
Prometheus point at trace IDs Tempo never received. Clicking such a
dot on the p95 panel returns "trace not found." Exemplars on
slow-bucket dots still resolve (those traces match the `keep-slow`
policy), so the diagnostic value isn't lost — but the demo
experience is poor.

V3 PR 9 raised the baseline to **25%**. Errors and slow traces are
still always kept (the load-bearing diagnostic policies), and 75% of
fast trace volume is still discarded — the storage savings story
survives. The trade-off is explicit: ~5× the baseline volume buys
reliable exemplar click-through.

Production paths to fully solve this (none implemented in V3): match
SDK head-sampling rate to the tail-sampling baseline, or use OTel's
consistent trace-ID-based sampling so the SDK and collector make the
same decision deterministically.

## What's next (V4 candidates)

- **Alertmanager** with at least one notification channel (Slack
  webhook is one container + ~10 lines of config). The Prometheus
  alert rules from PR 7 are wired; only routing is missing.
- **DLQ replay tool** — `cmd/dlq-replay/` admin binary that consumes
  from `*.dlq`, optionally rewrites the body, republishes to the
  source queue. Couples nicely with a `max-redelivery` limit on the
  source queues to break poison loops.
- **Consistent SDK + tail sampling** — match SDK head-sampling to the
  tail baseline (or use trace-ID-based sampling) so exemplars and
  Tempo storage stay aligned. Closes the click-through gap PR 9 only
  partially solved.
- **TypeScript service** — port one Go service to TS (or add a tiny
  TS frontend) to demonstrate cross-stack trace continuity.
- **Horizontal scaling** — two `enricher` instances; verify
  consumer-group fairness and the dashboard's per-instance RED.
- **Exemplars on the metrics-side of consumer paths** — currently
  exemplars exist on HTTP histograms; messaging consume duration
  could carry them too.
- **Production log gating** — the per-event INFO logs (PR 11) are
  fine for portfolio demo but loud at scale. Gate behind
  `LOG_EVENTS=true` once volume warrants.

## Reading

- Google SRE book ch. 4–6 (SLOs, error budgets) — `https://sre.google/books/`
- SRE workbook ch. 5 (multi-window multi-burn-rate alerts) — `https://sre.google/workbook/alerting-on-slos/`
- OpenTelemetry spec — `https://opentelemetry.io/docs/specs/otel/`
- W3C Trace Context — `https://www.w3.org/TR/trace-context/`
- Kleppmann, *DDIA* ch. 11 (stream processing)
