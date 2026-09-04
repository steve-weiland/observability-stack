# Observability Stack — Event-Driven Pipeline

| Field   | Value         |
|---------|---------------|
| Version | 0.9 (V3 complete) |
| Author  | Steve Weiland |
| Date    | 2026-09-04    |
| Status  | Released      |

---

## 1. Overview

A four-service Go event pipeline — HTTP intake → RabbitMQ → enrichment
consumer (calls a sibling HTTP API) → RabbitMQ → persistence consumer →
Postgres — built deliberately under-instrumented so V2's observability
work has concrete pain to point at.

V1 wires the pipeline end-to-end and emits OpenTelemetry traces from the
two HTTP services (`intake-api` and `enrichment-api`) only. Context
**is not** propagated across the AMQP boundary, the consumers do not
start traces of their own, the database driver is not instrumented, and
no Prometheus metrics are exposed. The result: a Grafana / Tempo trace
view shows a one-span tree per request — every other hop is invisible.
That is the load-bearing V1 → V2 lesson.

V2 closes every V1 gap, one mechanism per F-row, plus three new
deliverables called for by the study plan (structured-log/trace
correlation, tail sampling, one runbook). Each fix lands as its own
PR; the V1 chaos scripts stay in the repo as the regression suite —
a V2 PR is "done" when its V1 symptom no longer reproduces and no
prior V2 PR's symptom regresses.

V2 PR order (one PR each):
1. **F1** — AMQP `traceparent` inject/extract on every queue boundary.
2. **F3** — `otelsql` query spans on the persistence service.
3. **F4** — Prometheus pipeline + RED metrics on every service +
   `/metrics`-side scrape config + Grafana dashboard + SLO definition +
   multi-window multi-burn-rate alert. (F2 is fixed transitively by
   F1 + F3 once cross-service traces exist.)
4. **F5** — Per-source dead-letter queues + Grafana panel for DLQ depth.
5. Structured JSON logs with `trace_id`/`span_id` injection (`log/slog`).
6. Tail sampling in the collector — keep all errors + slow + 25% baseline.
7. `RUNBOOK.md` — one runbook per the study plan, scoped to the
   highest-blast-radius V2 alert (burn-rate page).

V3 stretches the stack toward production-realistic observability
without changing the V2 service surface. Four PRs:

8. **Loki + Grafana Alloy** for log aggregation. Alloy discovers Docker
   containers, parses our `log/slog` JSON, and writes to Loki. Tempo's
   "Trace to logs" deep-link on a span jumps to the matching log lines.
9. **Exemplars** — bind a metric histogram bucket sample to a trace ID,
   so the p95 panel can deep-link to a representative slow trace.
10. **USE metrics** (Utilisation / Saturation / Errors) on RabbitMQ +
    Postgres + the host, via OTel collector receivers
    (`postgresqlreceiver`, `hostmetricsreceiver`) feeding the existing
    metrics pipeline. New `Resources — USE` dashboard cross-linked
    from RED.
11. **Showcase traffic driver** (`make showcase`) — drives steady +
    bursty + slow + poison traffic for 5 min so every dashboard
    panel does something interesting on demand. Live demo aid.

---

## 2. Definitions

| Term | Definition |
|------|------------|
| Span | An OpenTelemetry unit of work — a named, timed operation with a parent span ID, attributes, and events. |
| Trace | A directed acyclic graph of spans sharing a `trace_id`, representing one logical request through the system. |
| `traceparent` | The W3C Trace Context HTTP header (also reused on AMQP message properties) that carries `trace_id` + `span_id` + flags between processes. |
| Context propagation | Inject `traceparent` on outbound, extract on inbound, so child spans on the receiver attach to the parent on the sender. The defining mechanism that makes a trace cross process boundaries. |
| OTLP | OpenTelemetry Protocol — the wire format SDKs use to ship telemetry to the collector (gRPC or HTTP). |
| OTel collector | A standalone process that receives OTLP, applies optional processing (batch, filter, sample), and exports to backends (Tempo, Prometheus, etc.). |
| Tempo | Grafana's trace store; the V1/V2 trace backend behind the collector's `otlp` exporter. |
| Event | A JSON document accepted at `POST /events` that travels through the pipeline and is ultimately persisted to Postgres. |
| Enrichment | A second HTTP call (`enricher` → `enrichment-api`) that augments the event before persistence. Used here purely as a tracing waypoint; the enrichment payload is canned. |
| AMQP carrier | *(V2)* A small adapter that exposes `amqp.Table` (the message-properties Headers map) as an OTel `propagation.TextMapCarrier`. Lets the standard W3C propagator inject/extract `traceparent` against AMQP messages. |
| `otelsql` | *(V2)* `github.com/XSAM/otelsql` — wraps a `database/sql/driver.Driver` so every `ExecContext`/`QueryContext` emits a child span with `db.system`, `db.statement` (parameterized), and `db.operation` attributes. Replaces the bare `sql.Open("pgx", …)` from V1 §3.7. |
| RED metrics | *(V2)* Rate, Errors, Duration — the three per-endpoint metrics that drive request-path SLOs. Recorded on every HTTP server handler and every AMQP consumer in V2. |
| SLO | *(V2)* Service-level objective. V2 defines one: 99% of `POST /events` requests return 2xx in ≤500 ms over a rolling 28-day window. |
| Error budget | *(V2)* `1 − SLO_target` of the same window. For V2's 99%/28d SLO, the budget is 1% of 28d ≈ 6h 43m of allowable failure. |
| Burn rate | *(V2)* Multiple of the steady-state error rate that would exhaust the budget. A 1× burn rate burns the budget exactly over the window; 14.4× burns it in 2h. |
| Multi-window multi-burn-rate alert | *(V2)* The Google SRE-workbook alerting pattern: page when the short-window burn AND a longer-window burn both exceed thresholds simultaneously, so noisy single-blip alerts are filtered and slow burns aren't missed. |
| DLQ | *(V2)* Dead-letter queue. A second queue paired with each source queue; messages whose handler nacks with `requeue=false` are routed there instead of dropped. |
| Tail sampling | *(V2)* Collector-side sampling that runs *after* a full trace is assembled. Lets you keep all error traces + slow traces + a small percentage of everything else, instead of head-sampling at random which loses error context. |
| Trace-correlated log | *(V2)* A structured (JSON) log line with `trace_id` and `span_id` fields drawn from the active span context, so a Tempo trace can deep-link to its log lines and vice versa. |
| Runbook | *(V2)* A short markdown doc per high-severity alert: what fired, what to check first, what to roll back, who to escalate to. V2 ships one (for the burn-rate page). |

---

## 3. Requirements

Requirements use [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) keywords:
**MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, **MAY**.

### 3.1 System Components

| ID | Requirement |
|----|-------------|
| `OBS‑01` | The system **MUST** consist of four Go services: `intake-api`, `enricher`, `enrichment-api`, `persister`. |
| `OBS‑02` | The system **MUST** run a single-node RabbitMQ broker. |
| `OBS‑03` | The system **MUST** run a single-node Postgres. |
| `OBS‑04` | The system **MUST** run an OpenTelemetry collector with an OTLP/gRPC receiver and a Tempo exporter. |
| `OBS‑05` | The system **MUST** run Grafana with Tempo wired as a datasource for the trace explorer. |
| `OBS‑06` | The full stack — at v3.0.0, twelve processes: 4 Go services + RabbitMQ + Postgres + OTel collector + Tempo + Prometheus + Grafana + Loki + Alloy — **MUST** be brought up by `docker compose up`. The original V1 surface was eight; V2 added Prometheus; V3 added Loki + Alloy. |

### 3.2 Topics / Queues

| ID | Requirement |
|----|-------------|
| `OBS‑10` | The broker **MUST** declare two queues: `raw-events` and `enriched-events`. |
| `OBS‑11` | Both queues **MUST** be durable; messages **MUST** be published with `delivery_mode=2` (persistent). |
| `OBS‑12` | Consumers **MUST** use manual acknowledgement (`auto_ack=false`) and ack only after successful processing. *(Standard correctness, not the V1 lesson.)* |
| `OBS‑13` | The broker **MUST NOT** declare a dead-letter queue. Poison messages stalling a queue are a documented V1 failure (§6 F5) and a V2 fix. |

### 3.3 Intake API

| ID | Requirement |
|----|-------------|
| `OBS‑20` | `intake-api` **MUST** expose `POST /events` accepting JSON. |
| `OBS‑21` | `intake-api` **MUST** generate a UUIDv4 `eventId` server-side. |
| `OBS‑22` | `intake-api` **MUST** publish one AMQP message to `raw-events` with `routing_key=raw-events`, `content_type=application/json`, `message_id=<eventId>`, body = `Event` JSON. |
| `OBS‑23` | `intake-api` **MUST** respond `202 Accepted` with `{ "eventId": "<uuid>" }`. |
| `OBS‑24` | `intake-api` **MUST** expose `GET /healthz` → `200 {"status":"ok"}`. |
| `OBS‑25` | `intake-api` **MUST** be wrapped in `otelhttp` middleware so every `POST /events` produces a server span exported to the collector. |
| `OBS‑26` | The AMQP `Publish` helper **MUST** create a producer span (`SpanKind=PRODUCER`) but **MUST NOT** inject `traceparent` onto the AMQP `Headers` map. The producer span exists locally; the context never crosses the wire. This is the publisher half of §6 F1. |

### 3.4 Event Message Format

| ID | Requirement |
|----|-------------|
| `OBS‑30` | `Event` JSON: `{ eventId, source, payload, receivedAt }`. |
| `OBS‑31` | `source` **MUST** come from the request body; `payload` is an arbitrary JSON object. |
| `OBS‑32` | `receivedAt` **MUST** be server-assigned ISO-8601 UTC at intake. |
| `OBS‑33` | After enrichment, the message published to `enriched-events` **MUST** be `{ ...Event, enrichment: { tier, region, fetchedAt } }`. |

### 3.5 Enricher Consumer

| ID | Requirement |
|----|-------------|
| `OBS‑40` | `enricher` **MUST** consume `raw-events` with `prefetch_count=10`. |
| `OBS‑41` | `enricher` **MUST** call `enrichment-api` via HTTP `GET /enrich/:eventId` for each message. |
| `OBS‑42` | The HTTP client **MUST** be wrapped in `otelhttp.NewTransport` so the outbound call produces a client span. |
| `OBS‑43` | `enricher` **MUST** publish the enriched event to `enriched-events` with `message_id=<eventId>`. |
| `OBS‑44` | The AMQP `Consume` helper **MUST** wrap each delivery in a consumer span (`SpanKind=CONSUMER`) but **MUST NOT** extract `traceparent` from `delivery.Headers`. The span is therefore a root on every delivery — disconnected from the producer span. This is the consumer half of §6 F1. |
| `OBS‑45` | The enricher's outbound `Publish` is governed by `OBS-26` — same producer span, same missing inject. |
| `OBS‑46` | On `enrichment-api` failure (5xx or timeout) the consumer **MUST** nack with `requeue=true` once, then on the second failure nack with `requeue=false` (message is dropped — there is no DLQ in V1; F5). |

### 3.6 Enrichment API

| ID | Requirement |
|----|-------------|
| `OBS‑50` | `enrichment-api` **MUST** expose `GET /enrich/:eventId` returning `{ tier, region, fetchedAt }` with a deterministic mapping from `eventId` (e.g., hash → `["gold","silver","bronze"][h % 3]`). |
| `OBS‑51` | `enrichment-api` **MUST** be wrapped in `otelhttp` middleware; the inbound span **MUST** attach to the caller's span via standard W3C extraction (the HTTP path **does** propagate context — only the AMQP path doesn't). |
| `OBS‑52` | `enrichment-api` **MUST** add a configurable `LATENCY_MS` (default 0) of `time.Sleep` before responding, used by §6 F2. |
| `OBS‑53` | `enrichment-api` **MUST** expose `GET /healthz`. |

### 3.7 Persister Consumer

| ID | Requirement |
|----|-------------|
| `OBS‑60` | `persister` **MUST** consume `enriched-events` with `prefetch_count=10`. |
| `OBS‑61` | `persister` **MUST** insert the event into table `events(event_id UUID PK, source TEXT, payload JSONB, enrichment JSONB, received_at TIMESTAMPTZ, persisted_at TIMESTAMPTZ DEFAULT now())`. |
| `OBS‑62` | `persister` **MUST** use `database/sql` with the `pgx` stdlib driver. |
| `OBS‑63` | `persister` **MUST NOT** wrap the SQL driver with `otelsql` or any equivalent query-span instrumentation — V1 limitation behind §6 F3. |
| `OBS‑64` | `persister`'s `Consume` is governed by `OBS-44` — consumer span emitted, no `traceparent` extracted. The INSERT below has no child span (`OBS-63`), so the persister's tree is a single root span per delivery. |
| `OBS‑65` | On insert failure the consumer **MUST** nack with `requeue=true` (idempotency on PK conflict is acceptable: a no-op), pacing the requeue with a short context-aware delay — an immediate nack redelivers at full speed across the prefetch window during a DB outage, flooding the telemetry pipeline with its own retries. |

### 3.8 Telemetry Pipeline

| ID | Requirement |
|----|-------------|
| `OBS‑70` | All four services **MUST** export traces via OTLP/gRPC to `otel-collector:4317`. |
| `OBS‑71` | The collector **MUST** export to Tempo via OTLP. |
| `OBS‑72` | Sampling **MUST** be head-based at 100% (`AlwaysOn`). Tail sampling and head-rate sampling are V2. |
| `OBS‑73` | Each service **MUST** set `service.name`, `service.version`, and `deployment.environment=dev` resource attributes. |
| `OBS‑74` | Logs **MAY** be plain text on stdout in V1. Structured JSON + trace-ID linking is V2. |
| `OBS‑75` | Prometheus / metrics export **MUST NOT** be wired in V1. The collector pipeline has no metrics receiver/exporter; services do not start a Prometheus HTTP handler. *(Inverted in V2.)* |

### 3.9 Operational

| ID | Requirement |
|----|-------------|
| `OBS‑80` | Each service **MUST** handle `SIGTERM` with graceful shutdown (drain consumer prefetch, close AMQP channel + connection, flush trace exporter, exit ≤ 10 s). |
| `OBS‑81` | Each service **MUST** read connection strings (`AMQP_URL`, `POSTGRES_URL`, `OTEL_EXPORTER_OTLP_ENDPOINT`, etc.) from environment variables. |
| `OBS‑82` | A `Makefile` **MUST** expose targets `up`, `down`, `logs`, `seed` (POSTs N synthetic events). |
| `OBS‑83` | A `chaos/` directory **MUST** contain reproducible scripts to trigger each §6 failure mode. The chaos scripts are the deliverable artifact — V2's progress is measured by re-running them. |

### 3.10 V2 — AMQP context propagation (closes F1)

| ID | Requirement |
|----|-------------|
| `OBS‑100` | `amqpx.Publish` **MUST** inject `traceparent` (and `tracestate`) onto `amqp.Publishing.Headers` using the global `propagation.TextMapPropagator` (`W3C TraceContext`) via an `AmqpHeaderCarrier` adapter that exposes `amqp.Table` as a `TextMapCarrier`. |
| `OBS‑101` | `amqpx.Consume` **MUST** extract a `context.Context` from `delivery.Headers` using the same propagator + carrier, and use it as the parent of the consumer span. |
| `OBS‑102` | The producer span **MUST** include `messaging.message.conversation_id = <eventId>` (the V2-assigned name for the eventId attribute, used to deep-link traces to DB rows in the runbook). |
| `OBS‑103` | Once `OBS-100` + `OBS-101` land, the F1 chaos artifact **MUST** invert: a single connected trace tree per `POST /events`, rooted at `intake-api`'s server span, with descendants spanning all four services. |

### 3.11 V2 — Database query spans (closes F3)

| ID | Requirement |
|----|-------------|
| `OBS‑110` | `internal/pgstore.Open` **MUST** open the database via `otelsql.Open("pgx", url, otelsql.WithAttributes(semconv.DBSystemPostgreSQL))` instead of the V1 `sql.Open`. |
| `OBS‑111` | `otelsql.RegisterDBStatsMetrics` **MUST** be called on the returned `*sql.DB` so connection-pool metrics flow into the V2 metrics pipeline (§3.12). |
| `OBS‑112` | The persister's consumer span **MUST** therefore have a child `db.exec` span on every `INSERT`, with `db.system=postgresql`, `db.statement` (parameterized SQL), and `db.operation=INSERT`. |
| `OBS‑113` | F3 chaos artifact **MUST** invert: latency between the persister consumer span and its INSERT child is visible in Tempo without external timing. |

### 3.12 V2 — Metrics pipeline (closes F4)

| ID | Requirement |
|----|-------------|
| `OBS‑120` | Each service **MUST** initialise the OTel Metrics SDK with an OTLP/gRPC exporter pointed at `otel-collector:4317`. (The same collector endpoint as traces, but a different signal type.) |
| `OBS‑121` | Each HTTP service **MUST** record three RED metrics via `otelhttp` middleware's built-in instruments: `http.server.request.duration` (histogram), and the rate/error counts derivable from it. |
| `OBS‑122` | Each AMQP consumer **MUST** record `messaging.consume.duration` (histogram with `messaging.destination.name` + `outcome` ∈ `{ack,nack_requeue,nack_drop}` attributes — underscores, as emitted) and `messaging.consume.dropped` (counter incremented on nack_drop / DLQ route). |
| `OBS‑123` | The collector **MUST** be reconfigured with a metrics pipeline: `otlp` receiver → `batch` processor → `prometheus` exporter listening on `:8889` for Prometheus scrape. |
| `OBS‑124` | A **Prometheus** service **MUST** be added to compose, scraping `otel-collector:8889` every 15s with a 30-day local retention. |
| `OBS‑125` | Grafana **MUST** be reprovisioned with a Prometheus datasource (UID `prometheus`), and a single dashboard JSON (`deploy/grafana/provisioning/dashboards/red.json`) showing rate / error% / p95 latency per service, plus a panel for `messaging.consume.dropped` by queue. |
| `OBS‑126` | F4 chaos artifact **MUST** invert: `chaos/lossy.sh` produces a visible spike on the "messaging consume drops" panel within one scrape interval. |

### 3.13 V2 — Dead-letter queues (closes F5)

| ID | Requirement |
|----|-------------|
| `OBS‑130` | The broker **MUST** declare `raw-events.dlq` and `enriched-events.dlq` (durable, no consumer in V2). |
| `OBS‑131` | Each consumer queue **MUST** be declared with `x-dead-letter-exchange=""` and `x-dead-letter-routing-key=<queue>.dlq` so RabbitMQ routes nack-with-`requeue=false` deliveries to the corresponding DLQ. |
| `OBS‑132` | Consumer error policy: on terminal failure (parse error, repeated handler error past the redelivery budget) the consumer **MUST** nack with `requeue=false`. RabbitMQ then routes to the DLQ. The handler **MUST NOT** drop the message via any other path. |
| `OBS‑133` | The Grafana dashboard from `OBS-125` **MUST** include a "DLQ depth" panel reading `rabbitmq_queue_messages{queue=~".*\\.dlq"}` (scraped from RabbitMQ's built-in `rabbitmq_prometheus` plugin at `:15692/metrics/per-object` — no exporter container). |
| `OBS‑134` | F5 chaos artifact **MUST** invert: `chaos/poison.sh` results in exactly one message on `raw-events.dlq`, the dashboard panel reflects it, and no message is silently dropped. |

### 3.14 V2 — Structured logging with trace correlation

| ID | Requirement |
|----|-------------|
| `OBS‑140` | Each service **MUST** use `log/slog` with a JSON handler writing to stdout. |
| `OBS‑141` | Each log record **MUST** include `trace_id` and `span_id` fields drawn from the currently-active span context (via a small `slog.Handler` wrapper that reads `trace.SpanContextFromContext`). |
| `OBS‑142` | Records emitted outside any span context **MUST** omit those fields rather than write empty strings. |
| `OBS‑143` | Per-event log lines **MUST** include `event_id` as a top-level field for grep correlation across all four services. |

### 3.15 V2 — Tail sampling

| ID | Requirement |
|----|-------------|
| `OBS‑150` | The collector pipeline **MUST** include a `tail_sampling` processor between `batch` and the trace exporter. |
| `OBS‑151` | The tail-sampling policy **MUST** be: keep all traces with any error span; keep all traces longer than 500 ms; keep 25% of everything else. The 25% baseline (raised from 5% in V3 PR 9) ensures most exemplar `trace_id`s captured on the dashboard's histogram panels resolve to a stored trace — see also `OBS‑184`. |
| `OBS‑152` | Service SDKs **MAY** continue head-sampling at `AlwaysOn` (V1 `OBS-72`) — tail sampling at the collector dominates. |

### 3.16 V2 — SLO + error budget + burn-rate alert

| ID | Requirement |
|----|-------------|
| `OBS‑160` | The system **MUST** define one SLO: 99% of `POST /events` requests return 2xx in ≤500 ms, measured over a rolling 28-day window. |
| `OBS‑161` | The Grafana dashboard **MUST** include a stat panel showing remaining error-budget %, computed via PromQL against the http server-duration histogram. |
| `OBS‑162` | An alerting rule **MUST** fire on multi-window multi-burn-rate per the SRE workbook: page on (`burn_rate_1h > 14.4` AND `burn_rate_5m > 14.4`); ticket on (`burn_rate_6h > 6` AND `burn_rate_30m > 6`). |
| `OBS‑163` | `RUNBOOK.md` **MUST** exist at the repo root and **MUST** cover the burn-rate page: what fired, what to check first (Grafana dashboard panels, in order), the 90%-of-cases root cause for V2 (a poison-message storm not yet routed to DLQ), and rollback steps. |

### 3.17 V3 — Log aggregation (Loki + Alloy)

| ID | Requirement |
|----|-------------|
| `OBS‑170` | The system **MUST** run a single-binary `grafana/loki` instance with the filesystem chunk store + tsdb index (Q26). Retention **SHOULD** be ≥7 days. |
| `OBS‑171` | The system **MUST** run a `grafana/alloy` instance configured to discover Docker containers via the Docker API and ship their stdout to Loki (Q25). |
| `OBS‑172` | Alloy's processing pipeline **MUST** parse JSON log lines emitted by `internal/logsx`, promote `level` and `service.name` to Loki labels, and forward `trace_id` + `span_id` as structured metadata (high-cardinality fields stay out of the index). Non-JSON lines from infrastructure containers **MUST** pass through ungated. |
| `OBS‑173` | Grafana **MUST** be reprovisioned with a `loki` datasource (uid `loki`) and a derived field on `trace_id` linking to the Tempo datasource. |
| `OBS‑174` | The Tempo datasource **MUST** include a `tracesToLogsV2` block targeting the Loki datasource, with `service.name` mapped to the `service_name` Loki label. Clicking a span in Tempo **MUST** open a Loki query for that trace's logs. |
| `OBS‑175` | The RED dashboard **MUST** include a Loki Logs panel showing recent `ERROR` lines. |

### 3.18 V3 — Exemplars

| ID | Requirement |
|----|-------------|
| `OBS‑180` | Each service **MUST** record metric exemplars when a sampled trace is active (Q29). The OTel-Go default `trace_based` exemplar filter satisfies this; **MUST** be set explicitly via `OTEL_METRICS_EXEMPLAR_FILTER=trace_based` for reproducibility. |
| `OBS‑181` | The collector's `prometheus` exporter **MUST** be configured with `enable_open_metrics: true` so exemplars survive the OTLP→Prometheus conversion (Prometheus' exemplar storage only ingests the OpenMetrics text format). |
| `OBS‑182` | Prometheus **MUST** run with `--enable-feature=exemplar-storage` so the exemplars are persisted and queryable. |
| `OBS‑183` | The Grafana Prometheus datasource **MUST** include `exemplarTraceIdDestinations` mapping the `trace_id` exemplar label to the Tempo datasource. |
| `OBS‑184` | Histogram-based dashboard panels (HTTP p95, messaging consume p95) **MUST** opt-in to exemplar rendering via `"exemplar": true` on each query. Clicking a dot **MUST** open the matching trace in Tempo. |

### 3.19 V3 — USE metrics + Resources dashboard

| ID | Requirement |
|----|-------------|
| `OBS‑190` | The collector **MUST** include the `postgresqlreceiver` (Q27) polling Postgres every 15 s with the `obs` user. The pulled metrics flow through the existing `metrics` pipeline → Prometheus exporter on `:8889`. |
| `OBS‑191` | The collector **MUST** include the `hostmetricsreceiver` (Q28) with cpu / memory / load / disk / filesystem / network scrapers. `/proc` and `/sys` from the host **MUST** be bind-mounted into the collector at `/hostfs/{proc,sys}`, and the receiver **MUST** be configured with `root_path: /hostfs`. |
| `OBS‑192` | A new Grafana dashboard `Resources — USE` (uid `obs-use`) **MUST** ship in `deploy/grafana/provisioning/dashboards/use.json` with three rows: RabbitMQ U/S/E, Postgres U/S/E, Host U/S/E (Q30). |
| `OBS‑193` | The RabbitMQ row **MUST** read from the existing `rabbitmq_prometheus` plugin (no new scrape needed): U = connections + channels; S = total queue depth; E = disk-free + memory headroom. |
| `OBS‑194` | The Postgres row **MUST** read from the new `postgresqlreceiver` metrics: U = `postgresql_backends`; S = `postgresql_blocks_read_total` rate; E = `postgresql_rollbacks_total` + `postgresql_deadlocks_total` rates. |
| `OBS‑195` | The Host row **MUST** read from the new `hostmetricsreceiver` metrics: U = per-state CPU rate from `system_cpu_time` (the optional `system_cpu_utilization` metric stays off); S = `system_cpu_load_average_{1m,5m,15m}`; E = `system_memory_usage` by state. Each panel description **MUST** note the macOS-Docker-Desktop caveat that these are the Linux VM's metrics, not the host's. |
| `OBS‑196` | Both dashboards **MUST** carry a top-bar dashboard link (`links` field) cross-linking to the other (`tags: ["use"]` on RED, `tags: ["red"]` on USE). |
| `OBS‑197` | The `obs` Postgres user **MUST** retain the privileges granted by V1 migrations (full DB owner). The `postgresqlreceiver` queries `pg_stat_*` views which are accessible to a DB owner without additional grants. |
| `OBS‑198` | The `metrics` pipeline in `deploy/otel-collector.yaml` **MUST** list `[otlp, postgresql, host_metrics]` as receivers — the OTel-shipped service-side metrics path coexists with the resource-receiver path on the same exporter. |

### 3.20 V3 — Showcase traffic driver

| ID | Requirement |
|----|-------------|
| `OBS‑200` | `enrichment-api` **MUST** honour an `X-Latency-MS` HTTP header on `/enrich/`, sleeping the requested milliseconds before responding (Q31). The header **MUST** override the deployment-level `LATENCY_MS` env. |
| `OBS‑201` | `enricher` **MUST** read a `slow: bool` field from the consumed event's payload and forward `X-Latency-MS: 600` to `enrichment-api` when it's true. The flag is the per-event opt-in the showcase script uses. |
| `OBS‑202` | `chaos/showcase.sh` **MUST** drive a default 5 min run combining: ~3 events/sec steady, ~5% tagged `slow:true`, 1 poison message every 30 s on `raw-events`, 1 burst of 50 events at the 2-min mark. Override `DURATION_S=1800` for a 30-min variant. |
| `OBS‑203` | The `Makefile` **MUST** expose `make showcase` and `make showcase-long` targets. |

---

## 4. Inputs / Outputs

### HTTP — `intake-api`

```
POST /events
  source: string (required, ≤ 64 chars, [A-Za-z0-9_-])
  payload: object (required, arbitrary JSON, ≤ 16 KiB)

→ 202 Accepted
  eventId: string (UUIDv4)

→ 400 Bad Request
  error: "Human-readable message"
```

### HTTP — `enrichment-api`

```
GET /enrich/{eventId}

→ 200 OK
  tier: "gold" | "silver" | "bronze"
  region: "us" | "eu" | "ap"
  fetchedAt: string (ISO-8601)
```

### AMQP — `raw-events`

```
properties:
  message_id      = <eventId>
  content_type    = "application/json"
  delivery_mode   = 2 (persistent)
  headers         = {}            ← deliberately empty in V1; V2 will carry traceparent here
body: Event JSON (§3.4)
```

### AMQP — `enriched-events`

```
properties: same as raw-events
body: Event JSON augmented with `.enrichment` object (§3.4 `OBS-33`)
```

### Database

```sql
CREATE TABLE events (
  event_id     UUID PRIMARY KEY,
  source       TEXT NOT NULL,
  payload      JSONB NOT NULL,
  enrichment   JSONB NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL,
  persisted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Environment

```
AMQP_URL                          amqp://guest:guest@rabbitmq:5672/
POSTGRES_URL                      postgres://obs:obs@postgres:5432/obs?sslmode=disable
OTEL_EXPORTER_OTLP_ENDPOINT       http://otel-collector:4317
OTEL_SERVICE_NAME                 (per service)
ENRICHMENT_API_URL                http://enrichment-api:8081
LATENCY_MS                        (enrichment-api only; default 0)
PORT                              (per HTTP service; intake=8080, enrichment=8081)
```

### V2 — additional surface

```
GET  /metrics                                            — none in V1; V2 still has none on services (metrics ship via OTLP)
otel-collector :8889                                      — V2 prometheus exporter scrape target
prometheus     :9090                                      — V2 added; Grafana datasource
GET  rabbitmq:15692/metrics/per-object                    — V2 added; built-in rabbitmq_prometheus plugin, powers DLQ/queue-depth panels
```

```sql
-- V2 query patterns added by otelsql instrumentation; no schema change.
-- Each INSERT recorded as a span: db.system=postgresql, db.operation=INSERT,
-- db.statement="INSERT INTO events (...) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (event_id) DO NOTHING".
```

---

## 5. Out of Scope

Items that V1 deferred and V2 closes are listed in §3.10–3.16.
Items that V2 deferred and V3 closes are in §3.17–3.20. Items still
out of scope after V3:

- **Alertmanager + notification channels** — Prometheus alert rules from V2 PR 7 fire and surface in the firing-alerts banner + Prom `/alerts` page; routing (Slack/email/pager) stays a V4 candidate.
- **DLQ replay tool** — `make peek-dlq-*` and `make purge-dlq-*` targets exist (V3 PR 11); programmatic replay (DLQ → source queue with optional body rewrite) is V4.
- **Idempotent / transactional publish (RabbitMQ publisher confirms)** — if duplicate-publish-under-crash becomes a documented chaos artifact post-V3, it becomes a follow-up PR. The duplication question was Build 3's domain.
- **TypeScript service or frontend** — V4 candidate; port one Go service to TS or add a tiny TS frontend to demonstrate cross-stack trace continuity.
- **Authentication, multi-tenancy** — out of portfolio scope for this build.
- **Horizontal scaling** — single replica per service. V2's metrics surface already supports multiple consumer instances; running two `enricher`s for the demo is a V4 dashboard-exercise candidate.
- **Multi-cluster / multi-collector / hot-reload of collector config** — single collector instance, restart on config change.
- **Consistent SDK + tail-sampling alignment** — V3 PR 9 raised the baseline to 25% to keep exemplars usable; matching SDK head-sampling to the tail policy (or trace-ID-based sampling) would close the click-through gap fully. V4.
- **Production gating of per-event INFO logs** — V3 PR 11 logs per-event for demo visibility; gating behind `LOG_EVENTS=true` is V4 if real volume warrants.

---

## 6. V1 → V2 → V3 Chaos Table

V1 failures and V2 fixes side by side. The chaos scripts under `chaos/`
are the regression suite — each versioned PR is "done" when its row's
outcome holds AND no prior PR's row regresses. V3 deliverables are
listed below the V2 table; they don't invert a V1 chaos artifact, but
each carries its own observable verification.

| # | V1 outcome | V2 fix mechanism | V2 outcome (assertion to invert) | V2 PR |
|---|-----------|------------------|----------------------------------|-------|
| F1 | `make seed` produces three orphaned trees per `POST /events`: (a) intake-api server + amqp.publish; (b) raw-events consumer rooted, with HTTP client → enrichment-api server → enriched-events publisher; (c) enriched-events consumer rooted with no children. | W3C `traceparent` injected into `amqp.Publishing.Headers` on every Publish; extracted from `delivery.Headers` and used as the consumer-span parent on every Consume. (§3.10) | One single connected trace per request, rooted at intake-api's POST server span; persister consumer span is a leaf in that same tree (until F3 lands, then it has its own INSERT child). | **PR 1** |
| F2 | `LATENCY_MS=200` on enrichment-api; the slow hop is unfindable from V1 telemetry without grepping logs. | Transitively fixed by F1 + F3 — once cross-service traces exist with per-span durations, the slow hop is a 200ms span in Tempo. (No standalone code.) | Trace view shows `LATENCY_MS=200` as the duration of the enrichment-api server span; service-graph view in Grafana flags it. | (folded into PR 1 + PR 2) |
| F3 | Persister consumer span has no children; `INSERT` time is invisible. | `otelsql.Open("pgx", url)` instead of `sql.Open`. (§3.11) | Persister consumer span has a child `db.exec` span with `db.system=postgresql`, parameterised `db.statement`, and the actual INSERT duration. | **PR 2** |
| F4 | `chaos/lossy.sh` drops messages; no metric or panel reports the drop. | OTel metrics SDK on every service → OTLP/gRPC → collector `prometheus` exporter → Prometheus scrape → Grafana RED dashboard + drops panel. (§3.12) | `chaos/lossy.sh` causes a visible spike on the "messaging consume drops" panel within one scrape interval; SLO error-budget panel updates within the same window. | **PR 3** |
| F5 | `chaos/poison.sh` causes the bad message to vanish silently; no DLQ. | Per-source DLQ via `x-dead-letter-exchange`/`x-dead-letter-routing-key` queue args; consumers nack `requeue=false` for terminal failures. Grafana DLQ-depth panel reads the broker's built-in `rabbitmq_prometheus` plugin. (§3.13) | Exactly one message lands on `raw-events.dlq`; "DLQ depth" panel on the dashboard shows the increment. | **PR 4** |

V2 also adds three deliverables that aren't V1 inversions but the
study plan calls for:

| New deliverable | What it adds | V2 PR |
|---|---|-----|
| Structured JSON logs with `trace_id`/`span_id` | `log/slog` JSON handler wrapping span context; `event_id` always top-level for grep correlation. (§3.14) | **PR 5** |
| Tail sampling | Collector-side: keep all errors + slow + 25% baseline. (§3.15) | **PR 6** *(baseline raised to 25% in PR 9)* |
| Runbook | `RUNBOOK.md` for the burn-rate page. (§3.16) | **PR 7** |

V3 layered four more deliverables on top of V2 without changing the
service surface:

| New deliverable | What it adds | V3 PR | Verification |
|---|---|-----|---|
| Loki + Alloy | Log aggregation. Alloy discovers Docker containers, parses our slog JSON (`level` + `service.name` as labels, `trace_id`/`span_id` as structured metadata), ships to Loki. Tempo's `tracesToLogsV2` deep-link on a span. (§3.17) | **PR 8** | Click any span in Tempo → "Logs for this span" → Loki query for the trace_id |
| Exemplars | OTel-Go records `trace_id` exemplars on histogram buckets; collector emits OpenMetrics; Prometheus stores them; Grafana panels render dots that click-through to Tempo. Tail-sampling baseline raised 5%→25% so fast-bucket dots resolve reliably. (§3.18) | **PR 9** | Click a dot on the HTTP p95 panel → Tempo opens the matching trace |
| USE metrics | Collector adds `postgresqlreceiver` + `host_metrics` receivers feeding the existing metrics pipeline. New `Resources — USE` dashboard with 3 rows × 3 panels: RabbitMQ / Postgres / host U/S/E. Cross-link from RED. (§3.19) | **PR 10** | `make showcase` → USE dashboard → backends climb, load avg flickers |
| Showcase | `make showcase` drives 5-min steady + slow + poison + burst traffic. `payload.slow:true` propagates as `X-Latency-MS: 600` from enricher → enrichment-api. Per-event INFO logs make Loki Live tail useful. (§3.20) | **PR 11** | Run `make showcase`; every dashboard panel does something within ~2 min |

---

## 7. Resolved Decisions

| # | Question | Resolution |
|---|----------|------------|
| Q1 | Which transport — Kafka, RabbitMQ, NATS, SQS? | **RabbitMQ.** Single docker image, mgmt UI gives queue-depth eyeballing for free, AMQP propagation is mechanically equivalent to Kafka headers. Kafka would reuse Build 3 muscle memory but pulls in KRaft setup; SQS would need LocalStack. The propagation lesson is identical regardless. |
| Q2 | Heterogeneous transports (Kafka + RabbitMQ) to demonstrate cross-protocol propagation? | **No** in V1 — single transport keeps the chaos scripts tight. May revisit in V3 if the portfolio narrative wants it. |
| Q3 | Trace backend — Tempo, Jaeger, Honeycomb, Datadog? | **Tempo.** Single docker image, native Grafana datasource, OTLP-in. Jaeger is fine but adds a second UI. Honeycomb/Datadog are SaaS — fine for production work but out of scope for a self-contained `docker-compose up` portfolio. |
| Q4 | All-Go or include TypeScript in V1? | **All-Go in V1.** TS was a V2 stretch candidate that didn't land in V2 or V3; remains a V4 candidate (port one service or add a tiny dashboard frontend). |
| Q5 | OTel SDK + collector, or SDK direct-to-backend? | **Collector.** The collector is the production-realistic shape (sampling, batching, multi-backend fan-out happen in one process), and V2's tail-sampling lesson lives there. |
| Q6 | DB driver — `pgx` native or `database/sql` + `pgx/stdlib`? | **`database/sql` + `pgx/stdlib`.** Required for `otelsql` interop in V2 (which is the F3 fix). Pure `pgx` would force `otelpgx` instead — fine but two-tracks; pick one. |
| Q7 | Where does the "another API" live? | **In-compose `enrichment-api` Go service.** Public APIs introduce flake; a sibling service keeps everything traced. |
| Q8 | RabbitMQ confirms / publisher acks in V1? | **No.** Skip publisher confirms; `OBS-22` publishes blind. Adding confirms is a V2 fix only if duplicate-publish under crash becomes a documented chaos artifact. |
| Q9 | Deliberate-bug encoding — config flag or hardcoded? | **Hardcoded omission** (no `traceparent` inject/extract code at all). A config flag would muddy the V1→V2 diff; the goal is for the V2 PR to **add** propagation code, not flip a flag. |
| Q10 | One queue or two? | **Two** (`raw-events` + `enriched-events`). Two AMQP boundaries = two places trace context must be threaded; the chaos artifact is more visible on a tree with three orphaned subtrees than with two. |
| Q11 | Persistence — Postgres, MySQL, SQLite? | **Postgres.** `otelsql` works with all three; Postgres has the richest semantic-conventions support and is consistent with Build 3. |
| Q12 | Grafana datasource for Tempo — provisioning file or click-through? | **Provisioning YAML** under `grafana/provisioning/`. Click-through setup is fine for a tutorial but breaks `docker-compose up` reproducibility. |
| Q13 | V1 Grafana dashboard JSON, or just the Tempo trace explorer? | **Trace explorer only.** Pre-built dashboards belong to V2's RED/SLO surface; the absence of dashboards reinforces F4's "unanswerable from the dashboard" point. |
| Q14 | Grafana host port? | **`3030`.** `3000` collides with another local app on this dev box (also forced Build 4 off `3000`). Service host ports: **`intake-api 8090`** (container `8080`; host `8080` squatted by another local backend), `enrichment-api 8081`, RabbitMQ AMQP `5672` / mgmt UI `15672`, **Postgres `6432`** (container `5432`; host `5432` squatted by another local Postgres, same as Build 3), OTel collector `4317`, Tempo `3200`. |
| Q15 | Seed script — constant volume or Poisson burst? | **Steady stream at 1 req/s.** Matches the shape V2's RED dashboards will consume; saves rework. |
| Q16 | AMQP propagator carrier — implement a small `AmqpHeaderCarrier` ourselves, or pull `otelamqp` (`github.com/Azure/azqueue`-style libs)? | **Implement ourselves**, ~25 lines in `internal/amqpx/propagation.go`. The propagator API (`TextMapCarrier`) is tiny; an external dep buys nothing and obscures the V1→V2 diff. The carrier reads/writes `amqp.Table` (`map[string]any`) — values are `string` per W3C; we coerce on Get. |
| Q17 | Pure `pgx` instrumentation (`otelpgx`) vs. `database/sql` + `otelsql`? | **`otelsql`.** Locked in V1 Q6 — `database/sql` + `pgx/stdlib` is the V1 driver; V2's diff is the wrapper, not a driver swap. |
| Q18 | Metrics SDK choice — OTel metrics SDK vs. `prometheus/client_golang` directly? | **OTel metrics SDK** with OTLP/gRPC exporter to the collector; collector exposes Prometheus on `:8889`. Single SDK story across traces+metrics; the collector's `prometheus` exporter does the format conversion. The trade-off: one extra hop and a separate scrape config. Direct `client_golang` would skip the hop but split the SDK story. |
| Q19 | Prometheus deployment — full Prom server in compose, or just expose scrape endpoint and let user attach external? | **Full Prom server in compose** (`prom/prometheus` v3.x — pinned in docker-compose.yml), 30-day retention, Grafana datasource pointed at it. `docker compose up` must produce a working dashboard end-to-end without external dependencies. |
| Q20 | SLO target? | **99% of `POST /events` return 2xx in ≤500 ms over a rolling 28-day window.** Picked because (a) a single-objective SLO is enough portfolio surface; (b) 99%/28d is the canonical SRE-workbook example, so the burn-rate math is easy to validate against a known reference; (c) ≤500ms is comfortably above the V1 happy-path budget (~50ms) so the alert isn't dominated by noise. |
| Q21 | DLQ shape — per-source queues or a single shared DLQ? | **Per-source.** `raw-events.dlq` and `enriched-events.dlq`. Standard pattern; lets the dashboard show drop rate per producer queue. |
| Q22 | Tail-sampling policy? | **Three-policy stack: keep all errors; keep all traces > 500 ms; keep 25% of everything else.** Matches the SLO target so any SLO-violating request is preserved by definition. *(Baseline started at 5% in V2 PR 6; V3 PR 9 raised it to 25% to make exemplar click-through reliable — see README "Exemplars vs tail sampling".)* |
| Q23 | Structured logging library? | **`log/slog` (stdlib).** Go 1.21+. JSON handler. Single small wrapper to inject `trace_id`/`span_id` from span context. No external dep. |
| Q24 | Burn-rate alert shape? | **Multi-window multi-burn-rate** per the SRE workbook §5: page on (1h × 14.4 AND 5m × 14.4); ticket on (6h × 6 AND 30m × 6). Two-window AND filters single-blip noise without hiding sustained slow burns. |
| Q25 | Log shipper — Promtail or Grafana Alloy? | **Alloy.** Promtail was deprecated in 2024 in favour of Alloy. Alloy is single-binary, has the same docker-discovery story, and uses the OTel-shaped config language. New portfolio code should use the current standard. |
| Q26 | Loki — single-binary or microservices? | **Single-binary** (`grafana/loki:3.x`) with `tsdb` index + filesystem chunk store (`boltdb-shipper` is the deprecated predecessor). Matches Tempo's V2 deployment shape. |
| Q27 | Postgres metrics — `postgres_exporter` or OTel `postgresqlreceiver`? | **`postgresqlreceiver`** in the existing collector. Keeps everything OTel-native (the original Build 5 choice); one fewer container; receiver feeds the same metrics pipeline that already exports to `:8889`. |
| Q28 | Host metrics — `node_exporter` or OTel `hostmetricsreceiver`? | **`hostmetricsreceiver`.** Same single-SDK rationale as Q27. Caveat: on macOS Docker Desktop these are the Linux VM's metrics, not the host's. Documented in the dashboard panel description. |
| Q29 | Exemplar reservoir? | **OTel-Go default per-bucket histogram exemplars** with the `trace_based` filter (`OBS‑180`; set explicitly via `OTEL_METRICS_EXEMPLAR_FILTER`). Per-bucket samples cover the latency distribution; the dot is the trace-id deep-link target. |
| Q30 | One dashboard or two? | **Two**, cross-linked. RED stays the day-to-day. New `Resources — USE` (uid `obs-use`) opens with one click from RED and vice-versa. RED is already 9 panels — adding 8 USE panels would push the SLO surface below the fold. |
| Q31 | Showcase — service-side latency header (`X-Latency-MS`) or restart-with-LATENCY_MS=600? | **Header.** Five-line addition to `enrichment-api`, no mid-run rebuilds breaking the trace flow. The header path is portfolio-cleaner — the slow-event mechanism is parameterised per-event rather than per-deployment. |

---

## 8. Open Questions

| # | Question | Owner | Due |
|---|----------|-------|-----|
| *(none — all V1 questions resolved)* | | | |

---

## 9. Revision History

| Version | Date       | Author        | Notes |
|---------|------------|---------------|-------|
| 0.1     | 2026-05-05 | Steve Weiland | Initial V1 draft — 4-service Go pipeline (intake-api / enricher / enrichment-api / persister) on RabbitMQ + Postgres, OTel collector + Tempo + Grafana. Deliberate omissions: AMQP context propagation, `otelsql`, Prometheus, structured logs, SLO. F1–F5 failure modes documented with V2 fix mapping. Resolved Q1–Q12; Q13–Q15 open. |
| 0.2     | 2026-05-05 | Steve Weiland | Closed Q13 (trace explorer only, no V1 dashboards), Q14 (Grafana on host port `3030`; full port matrix locked), Q15 (seed at 1 req/s steady). §8 now empty. |
| 0.3     | 2026-05-05 | Steve Weiland | Reconciled `OBS-26`/44/45/64 with the implementation: producer + consumer spans **do** exist in V1 (otherwise the persister is invisible and the F1 evidence is asymmetric). The deliberate omission is purely traceparent inject/extract on AMQP. F1 row in §6 rewritten to describe the three concrete trees. |
| 0.4     | 2026-05-05 | Steve Weiland | V2 draft. Added §3.10–3.16 (AMQP propagation, otelsql, metrics pipeline, DLQ, structured logs with trace correlation, tail sampling, SLO + burn-rate alert). Inverted §6 chaos table to V1→V2 form with PR mapping. §5 rewritten — V2 closes most V1 deferrals, only exemplars/USE/Loki/TS/scaling/auth remain out of scope. Resolved Q16–Q24. |
| 0.5     | 2026-05-07 | Steve Weiland | V2 implementation complete. All 7 V2 PRs merged: PR 1 (F1 / AMQP propagation), PR 2 (F3 / otelsql), PR 3 (F4 / metrics + dashboard), PR 4 (F5 / DLQs), PR 5 (structured logs), PR 6 (tail sampling), PR 7 (SLO recording rules + burn-rate alerts + RUNBOOK.md). All chaos artifacts inverted; all `OBS-1xx` requirements satisfied. |
| 0.6     | 2026-05-07 | Steve Weiland | V3 draft. §1 extended with the V3 PR sequence (PRs 8-11): Loki + Alloy, exemplars, USE metrics, showcase traffic driver. Resolved Q25-Q31. §3.17–3.19 to be added per-PR; spec bumps to "V3 complete" once all four merge. |
| 0.9     | 2026-09-04 | Steve Weiland | `OBS‑65`: insert-failure requeues are paced (context-aware delay, skipped on shutdown) so a Postgres outage retries ~1/s per prefetch slot instead of hot-spinning. Handler extracted and unit-tested in `cmd/persister`. |
| 0.8     | 2026-09-04 | Steve Weiland | Accuracy sweep after a full-repo review — the spec now matches what shipped: DLQ metrics come from the built-in `rabbitmq_prometheus` plugin, not a `rabbitmq_exporter` container (`OBS‑133`, §4, §6 F5); `outcome` values use underscores as emitted (`OBS‑122`); host CPU U reads `system_cpu_time` rates (`OBS‑195`); Q19/Q26/Q29 corrected to the shipped Prometheus line, `tsdb` Loki index, and `trace_based` exemplar filter. |
| 0.7     | 2026-05-07 | Steve Weiland | V3 implementation complete. All 4 V3 PRs merged: PR 8 (Loki + Alloy + Tempo→Logs), PR 9 (exemplars + tail-sampling baseline 5% → 25%), PR 10 (USE metrics + Resources dashboard), PR 11 (showcase traffic driver, X-Latency-MS header + payload.slow). §3.17–3.20 added. `OBS‑170` to `OBS‑203` satisfied. |
