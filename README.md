# Observability Stack — Event-Driven Pipeline

A four-service Go event pipeline built **deliberately under-instrumented**
so V2's observability work has concrete pain to point at. V1 ships traces
from the two HTTP services only; every AMQP boundary breaks the trace
tree, the database driver is uninstrumented, and there are no metrics
or dashboards. V2 will close all five gaps.

| | |
|--|--|
| **Spec** | [`spec.md`](./spec.md) — RFC-2119 V1 requirements; `MUST NOT` clauses pin the deliberate gaps |
| **Status** | `v1.0.0` (in development). V1 = pipeline runs end-to-end, F1–F5 chaos artifacts reproducible. |
| **Stack** | Go 1.24 · RabbitMQ 3.13 · Postgres 16 · OpenTelemetry SDK + Collector 0.151 · Tempo 2.10 · Grafana 13.0 · `docker compose` |

---

## V1 in 30 seconds

```
                            ┌──── otelhttp span ────┐
   POST /events             │                        │
   ─────────────▶ intake-api ── raw-events ──▶ enricher ──▶ enrichment-api
                              (no traceparent)         │      (HTTP)
                                                       │
                                                       └── enriched-events ──▶ persister ──▶ Postgres
                                                                  (no traceparent)             (no otelsql)

   service-emitted spans:    ✓             ✗ (root)    ✓             ✗ (root)    ✗
```

- Both **HTTP** boundaries propagate context normally (intake's POST
  server span and the enricher's outbound HTTP call → enrichment-api's
  server span).
- Both **AMQP** boundaries emit producer + consumer spans, but **no
  traceparent flows through**. Every consumer span is therefore a fresh
  root.
- The persister's `INSERT` is invisible — no `otelsql` wrapper around
  the `pgx` driver, so the persister's tree is just one root consumer
  span (F3).

You should see **three orphaned trees** per logical event in Tempo:

| Tree | Spans | Why orphaned |
|---|---|---|
| 1. intake-api | `POST /events` server → `amqp.publish raw-events` producer | Producer span has nowhere to send the trace context |
| 2. enricher → enrichment-api | `amqp.consume raw-events` consumer → `HTTP GET enrich/...` client → enrichment-api server → `amqp.publish enriched-events` producer | Consumer span has no extracted parent (F1); HTTP propagation works inside the tree |
| 3. persister | `amqp.consume enriched-events` consumer | No INSERT child (F3); no extracted parent (F1) |

That fragmented trace tree is V1's portfolio artifact. V2's PR will
add ~30 lines (AMQP header inject + extract on each side, plus
`otelsql.Open`) and the same chaos script will produce a single
connected tree.

## Run it

```bash
make up          # docker compose up -d --build (9 services)
make seed        # POST 30 events at 1 req/s (Q15)
open http://localhost:3030/explore   # Grafana → Explore → Tempo → Search (or TraceQL)
make psql-count  # SELECT count(*) FROM events
make down        # tear it all down
```

> **In Grafana use Explore → Tempo → Search (or TraceQL), NOT Drilldown.**
> Drilldown queries Tempo's metrics-generator (`rate() by(...)`) which
> needs a Prometheus remote-write target — out of scope in V1, that's
> the F4 bug. To filter by service in TraceQL:
> `{ resource.service.name = "intake-api" }`. The Service-Name dropdown
> in Search may stay empty for the first ~minute until Tempo's
> tag-discovery catches up — skip the filter, all traces show anyway.

Host port matrix:

| Service | Port |
|---|---|
| intake-api | `:8090` (container `:8080`) |
| enrichment-api | `:8081` |
| RabbitMQ AMQP | `:5672` (mgmt UI `:15672`) |
| Postgres | `:6432` (container `:5432`) |
| OTel collector OTLP/gRPC | `:4317` |
| OTel collector Prometheus exporter | `:8889` *(V2 PR 3)* |
| Tempo HTTP API | `:3200` |
| Prometheus | `:9090` *(V2 PR 3)* |
| Grafana | `:3030` |

## V1 chaos scripts

Each maps to one row in `spec.md` §6 and one V2 fix.

| # | Script | V1 outcome | V2 fix |
|---|---|---|---|
| F1 | `make seed` then trace search | One POST → 3 unconnected traces in Tempo | AMQP header inject/extract on both queue boundaries |
| F2 | `LATENCY_MS=200 make rebuild && make seed` | Slow hop only findable by ad-hoc log timing | Service graph + per-span duration once F1 is fixed |
| F3 | trace view of a persister "received" span | Span ends at "received message" — `INSERT` invisible | `otelsql.Open` instead of `sql.Open` in `internal/pgstore` |
| F4 | `make lossy` | 50 POSTs, ~40 rows in `events`, no metric reports the drop | Prometheus scrape + `events_dropped_total` counter + Grafana panel |
| F5 | `make poison` | Bad-JSON message vanishes silently, no DLQ | Per-queue DLQ + dashboard panel |

## Project layout

```
observability-stack/
├── spec.md, README.md, Makefile, docker-compose.yml, Dockerfile
├── go.mod / go.sum                 single Go module, four cmd/ binaries
├── cmd/
│   ├── intake-api/                 HTTP producer — POST /events → raw-events queue
│   ├── enrichment-api/             HTTP enrichment service (LATENCY_MS knob for F2)
│   ├── enricher/                   raw-events consumer → HTTP → enriched-events publisher
│   └── persister/                  enriched-events consumer → Postgres INSERT
├── internal/
│   ├── event/                      shared Event + Enrichment structs
│   ├── otelinit/                   OTel SDK bootstrap (resource, OTLP/gRPC, AlwaysOn sampler)
│   ├── amqpx/                      AMQP wrapper — Connect/Declare/Publish/Consume
│   │                               (NO traceparent code — that's the V1 bug)
│   └── pgstore/                    sql.Open("pgx", …) + InsertEvent
│                                   (NO otelsql wrapper — that's the V1 bug)
├── deploy/
│   ├── otel-collector.yaml         OTLP→batch→OTLP/Tempo
│   ├── tempo.yaml                  single-binary, local disk
│   └── grafana/provisioning/       Tempo datasource (no dashboards in V1, by design — Q13)
├── migrations/001_events.sql       events(event_id PK, source, payload, enrichment, received_at, persisted_at)
└── chaos/
    ├── seed.sh                     Q15: 30 events at 1 req/s
    ├── lossy.sh                    F4 chaos
    └── poison.sh                   F5 chaos
```

## Why these decisions (V1)

**RabbitMQ over Kafka (Q1).** Single docker image, mgmt UI gives
queue-depth eyeballing for free, AMQP propagation is mechanically
identical to Kafka headers. Kafka would reuse Build 3 muscle memory
but pulls in KRaft setup; the propagation lesson is the same either
way.

**Tempo over Jaeger (Q3).** Single docker image, native Grafana
datasource, OTLP-in. Jaeger is fine but adds a second UI for the
reader to navigate.

**`database/sql` + `pgx/stdlib`, not native `pgx` (Q6).** `otelsql` is
the V2 fix for §6 F3; it wraps a `database/sql` driver. Using native
`pgx` would force `otelpgx` instead — equivalent but two-tracks.

**Hardcoded omission, not a feature flag (Q9).** No `traceparent`
inject/extract code exists at all. A flag would muddy the V1→V2 diff;
the goal is for V2's PR to **add** propagation code, not flip a
toggle.

**No dashboards, only the trace explorer (Q13).** Pre-built panels
belong to V2's RED/SLO surface. The absence of dashboards reinforces
F4's "unanswerable from the dashboard" point.

**All Go in V1 (Q4).** TypeScript lands in V2 stretch — port one
service to TS to demonstrate cross-stack trace continuity, or build a
tiny TS frontend that issues traced requests.

## What's next (V2)

Same four services, +1 PR per failure mode:

1. AMQP header inject/extract in `internal/amqpx` → F1 trace tree connects
2. `otelsql.Open` in `internal/pgstore` → F3 INSERT spans appear
3. Prometheus exporter on the collector + RED metrics in services + a
   dashboard panel + an SLO definition → F4 drop rate becomes visible
4. DLQ on both queues + dashboard panel → F5 poison messages no longer vanish
5. Structured JSON logs with `trace_id`/`span_id` → tail correlation
6. Tail sampling in the collector → bounded volume under load

The chaos scripts in this repo are the regression suite. Each V2 PR
should leave the V1 script *no longer reproducing* its symptom.

## Reading

- Google SRE book chapters 4–6 (SLOs, error budgets)
- OpenTelemetry spec overview — `https://opentelemetry.io/docs/specs/otel/`
- W3C Trace Context — `https://www.w3.org/TR/trace-context/`
- Kleppmann, *DDIA* — chapter 11 (stream processing)
