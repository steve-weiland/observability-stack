# Observability Stack — Event-Driven Pipeline

| Field   | Value         |
|---------|---------------|
| Version | 0.3 (draft)   |
| Author  | Steve Weiland |
| Date    | 2026-05-05    |
| Status  | Draft         |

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

V2 (a separate spec) adds: AMQP `traceparent` header inject/extract on
every queue boundary, `otelsql` query spans on the persistence service,
RED metrics + a Prometheus scrape, structured JSON logs with trace IDs,
an SLO definition with error budget, and one runbook.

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
| RED metrics | Rate, Errors, Duration — the three per-endpoint metrics that drive request-path SLOs. *(V2 only.)* |
| SLO / error budget | Service-level objective (e.g., 99% of `POST /events` < 500 ms over 28 days) and the budget for violation. *(V2 only.)* |
| Event | A JSON document accepted at `POST /events` that travels through the pipeline and is ultimately persisted to Postgres. |
| Enrichment | A second HTTP call (`enricher` → `enrichment-api`) that augments the event before persistence. Used here purely as a tracing waypoint; the enrichment payload is canned. |

---

## 3. Requirements

Requirements use [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) keywords:
**MUST**, **MUST NOT**, **SHOULD**, **SHOULD NOT**, **MAY**.

### 3.1 System Components

| ID | Requirement |
|----|-------------|
| OBS-01 | The system **MUST** consist of four Go services: `intake-api`, `enricher`, `enrichment-api`, `persister`. |
| OBS-02 | The system **MUST** run a single-node RabbitMQ broker. |
| OBS-03 | The system **MUST** run a single-node Postgres. |
| OBS-04 | The system **MUST** run an OpenTelemetry collector with an OTLP/gRPC receiver and a Tempo exporter. |
| OBS-05 | The system **MUST** run Grafana with Tempo wired as a datasource for the trace explorer. |
| OBS-06 | All eight processes (4 services + RabbitMQ + Postgres + collector + Tempo + Grafana) **MUST** be brought up by `docker-compose up`. (Grafana counts as one process; Tempo as a separate one.) |

### 3.2 Topics / Queues

| ID | Requirement |
|----|-------------|
| OBS-10 | The broker **MUST** declare two queues: `raw-events` and `enriched-events`. |
| OBS-11 | Both queues **MUST** be durable; messages **MUST** be published with `delivery_mode=2` (persistent). |
| OBS-12 | Consumers **MUST** use manual acknowledgement (`auto_ack=false`) and ack only after successful processing. *(Standard correctness, not the V1 lesson.)* |
| OBS-13 | The broker **MUST NOT** declare a dead-letter queue. Poison messages stalling a queue are a documented V1 failure (§6 F5) and a V2 fix. |

### 3.3 Intake API

| ID | Requirement |
|----|-------------|
| OBS-20 | `intake-api` **MUST** expose `POST /events` accepting JSON. |
| OBS-21 | `intake-api` **MUST** generate a UUIDv4 `eventId` server-side. |
| OBS-22 | `intake-api` **MUST** publish one AMQP message to `raw-events` with `routing_key=raw-events`, `content_type=application/json`, `message_id=<eventId>`, body = `Event` JSON. |
| OBS-23 | `intake-api` **MUST** respond `202 Accepted` with `{ "eventId": "<uuid>" }`. |
| OBS-24 | `intake-api` **MUST** expose `GET /healthz` → `200 {"status":"ok"}`. |
| OBS-25 | `intake-api` **MUST** be wrapped in `otelhttp` middleware so every `POST /events` produces a server span exported to the collector. |
| OBS-26 | The AMQP `Publish` helper **MUST** create a producer span (`SpanKind=PRODUCER`) but **MUST NOT** inject `traceparent` onto the AMQP `Headers` map. The producer span exists locally; the context never crosses the wire. This is the publisher half of §6 F1. |

### 3.4 Event Message Format

| ID | Requirement |
|----|-------------|
| OBS-30 | `Event` JSON: `{ eventId, source, payload, receivedAt }`. |
| OBS-31 | `source` **MUST** come from the request body; `payload` is an arbitrary JSON object. |
| OBS-32 | `receivedAt` **MUST** be server-assigned ISO-8601 UTC at intake. |
| OBS-33 | After enrichment, the message published to `enriched-events` **MUST** be `{ ...Event, enrichment: { tier, region, fetchedAt } }`. |

### 3.5 Enricher Consumer

| ID | Requirement |
|----|-------------|
| OBS-40 | `enricher` **MUST** consume `raw-events` with `prefetch_count=10`. |
| OBS-41 | `enricher` **MUST** call `enrichment-api` via HTTP `GET /enrich/:eventId` for each message. |
| OBS-42 | The HTTP client **MUST** be wrapped in `otelhttp.NewTransport` so the outbound call produces a client span. |
| OBS-43 | `enricher` **MUST** publish the enriched event to `enriched-events` with `message_id=<eventId>`. |
| OBS-44 | The AMQP `Consume` helper **MUST** wrap each delivery in a consumer span (`SpanKind=CONSUMER`) but **MUST NOT** extract `traceparent` from `delivery.Headers`. The span is therefore a root on every delivery — disconnected from the producer span. This is the consumer half of §6 F1. |
| OBS-45 | The enricher's outbound `Publish` is governed by OBS-26 — same producer span, same missing inject. |
| OBS-46 | On `enrichment-api` failure (5xx or timeout) the consumer **MUST** nack with `requeue=true` once, then on the second failure nack with `requeue=false` (message is dropped — there is no DLQ in V1; F5). |

### 3.6 Enrichment API

| ID | Requirement |
|----|-------------|
| OBS-50 | `enrichment-api` **MUST** expose `GET /enrich/:eventId` returning `{ tier, region, fetchedAt }` with a deterministic mapping from `eventId` (e.g., hash → `["gold","silver","bronze"][h % 3]`). |
| OBS-51 | `enrichment-api` **MUST** be wrapped in `otelhttp` middleware; the inbound span **MUST** attach to the caller's span via standard W3C extraction (the HTTP path **does** propagate context — only the AMQP path doesn't). |
| OBS-52 | `enrichment-api` **MUST** add a configurable `LATENCY_MS` (default 0) of `time.Sleep` before responding, used by §6 F2. |
| OBS-53 | `enrichment-api` **MUST** expose `GET /healthz`. |

### 3.7 Persister Consumer

| ID | Requirement |
|----|-------------|
| OBS-60 | `persister` **MUST** consume `enriched-events` with `prefetch_count=10`. |
| OBS-61 | `persister` **MUST** insert the event into table `events(event_id UUID PK, source TEXT, payload JSONB, enrichment JSONB, received_at TIMESTAMPTZ, persisted_at TIMESTAMPTZ DEFAULT now())`. |
| OBS-62 | `persister` **MUST** use `database/sql` with the `pgx` stdlib driver. |
| OBS-63 | `persister` **MUST NOT** wrap the SQL driver with `otelsql` or any equivalent query-span instrumentation — V1 limitation behind §6 F3. |
| OBS-64 | `persister`'s `Consume` is governed by OBS-44 — consumer span emitted, no `traceparent` extracted. The INSERT below has no child span (OBS-63), so the persister's tree is a single root span per delivery. |
| OBS-65 | On insert failure the consumer **MUST** nack with `requeue=true` (idempotency on PK conflict is acceptable: a no-op). |

### 3.8 Telemetry Pipeline

| ID | Requirement |
|----|-------------|
| OBS-70 | All four services **MUST** export traces via OTLP/gRPC to `otel-collector:4317`. |
| OBS-71 | The collector **MUST** export to Tempo via OTLP. |
| OBS-72 | Sampling **MUST** be head-based at 100% (`AlwaysOn`). Tail sampling and head-rate sampling are V2. |
| OBS-73 | Each service **MUST** set `service.name`, `service.version`, and `deployment.environment=dev` resource attributes. |
| OBS-74 | Logs **MAY** be plain text on stdout in V1. Structured JSON + trace-ID linking is V2. |
| OBS-75 | Prometheus / metrics export **MUST NOT** be wired in V1. The collector pipeline has no metrics receiver/exporter; services do not start a Prometheus HTTP handler. *(Inverted in V2.)* |

### 3.9 Operational

| ID | Requirement |
|----|-------------|
| OBS-80 | Each service **MUST** handle `SIGTERM` with graceful shutdown (drain consumer prefetch, close AMQP channel + connection, flush trace exporter, exit ≤ 10 s). |
| OBS-81 | Each service **MUST** read connection strings (`AMQP_URL`, `POSTGRES_URL`, `OTEL_EXPORTER_OTLP_ENDPOINT`, etc.) from environment variables. |
| OBS-82 | A `Makefile` **MUST** expose targets `up`, `down`, `logs`, `seed` (POSTs N synthetic events). |
| OBS-83 | A `chaos/` directory **MUST** contain reproducible scripts to trigger each §6 failure mode. The chaos scripts are the deliverable artifact — V2's progress is measured by re-running them. |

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
body: Event JSON augmented with `.enrichment` object (§3.4 OBS-33)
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

---

## 5. Out of Scope

V1 explicitly **does not** include any of the following. Each line names
the V2 (or later) feature that closes the gap:

- **Context propagation across AMQP** — V2 (the load-bearing lesson).
- **`otelsql` / `otelpgx` query spans** — V2.
- **Prometheus scrape, RED metrics, USE metrics** — V2.
- **Structured JSON logs with `trace_id`/`span_id` injection** — V2.
- **SLO + error-budget definition; alerting on burn rate** — V2.
- **Runbook** — V2 (one runbook per study-plan §Build 5).
- **Tail sampling, head-rate sampling, span filtering** — V2.
- **Exemplars (metric → trace links)** — V2 stretch.
- **Loki / log aggregation** — deferred indefinitely; stdout is sufficient until a real log volume problem appears.
- **Dead-letter queue** — V2.
- **Idempotent/transactional publish (RabbitMQ confirms)** — V2 if duplicate-publish under crash becomes a documented failure; otherwise out of scope here (the duplication question was Build 3's domain).
- **TypeScript service or frontend** — V2 stretch (port one Go service to TS to demonstrate cross-stack trace continuity).
- **Authentication, multi-tenancy** — out of portfolio scope.
- **Horizontal scaling** — single replica per service; V2 may run two `enricher` instances to demonstrate concurrent consumer behavior on the dashboard.

---

## 6. Deliberate V1 Failure Modes

These are the chaos artifacts. Each is reproducible from a script under
`chaos/` and each maps to exactly one V2 fix. The diff on the chaos
scripts (V1 fails → V2 passes) is the portfolio asset.

| # | Failure | How to trigger | Observable symptom in V1 | V2 fix |
|---|---------|----------------|--------------------------|--------|
| F1 | Trace tree fragments at queue boundary | `chaos/seed.sh` POSTs one event; open Grafana → Tempo → Search | Three orphaned trees per logical event: (a) intake-api server span → producer span on `raw-events` (2 spans); (b) consumer span on `raw-events` (root) → HTTP client span → enrichment-api server span → producer span on `enriched-events` (4 spans); (c) consumer span on `enriched-events` (root, no children — F3). No causal link between the three. | One line in `Publish` (Inject traceparent into Headers) + one line in `Consume` (Extract before starting the span) and the three trees fuse into one. |
| F2 | Latency spike is invisible | `LATENCY_MS=200` on `enrichment-api`; rerun `seed.sh`; try to find which hop got slower using only V1 telemetry | The intake span's duration looks normal; consumer logs say "processed in 213 ms" but no per-hop breakdown is visible. Engineer must add ad-hoc `printf` timing to find it. | OTel propagation + `otelsql` + Grafana service-graph view: the slow hop is visually obvious. |
| F3 | Postgres time is invisible | Persister inserts complete; the Tempo trace (when V2 fixes F1) has no `INSERT` span | The persister span ends at "received message"; everything between consume and ack is one opaque interval. | `otelsql` (or `otelpgx`) emits one span per query; latency, statement (parameterized), and error attach automatically. |
| F4 | "Are events being dropped?" — unanswerable | `chaos/lossy.sh` rejects every 10th message (nack `requeue=false`) | RabbitMQ mgmt UI shows publishes vs. acks but services emit no metrics. Grafana has no panel that says "drop rate." | Prometheus scrape + a `events_dropped_total` counter + a Grafana panel + an SLO that fires when drops > 0.1%. |
| F5 | One poison message stalls a queue | `chaos/poison.sh` publishes a malformed body; enricher fails to parse, requeue=true once, requeue=false on retry, message is dropped silently | No DLQ — the bad message vanishes; if requeue is left `true` the consumer loops forever processing it. | DLQ on both queues + a `dead-letter-queue` panel; OBS-46/65 redirect to DLQ rather than drop. |

(F1 is the load-bearing failure for the Build 5 portfolio narrative; F2
and F3 are the satisfying corollaries; F4 introduces metrics; F5 is
queue-correctness rather than observability and is included to keep V2
honest.)

---

## 7. Resolved Decisions

| # | Question | Resolution |
|---|----------|------------|
| Q1 | Which transport — Kafka, RabbitMQ, NATS, SQS? | **RabbitMQ.** Single docker image, mgmt UI gives queue-depth eyeballing for free, AMQP propagation is mechanically equivalent to Kafka headers. Kafka would reuse Build 3 muscle memory but pulls in KRaft setup; SQS would need LocalStack. The propagation lesson is identical regardless. |
| Q2 | Heterogeneous transports (Kafka + RabbitMQ) to demonstrate cross-protocol propagation? | **No** in V1 — single transport keeps the chaos scripts tight. May revisit in V3 if the portfolio narrative wants it. |
| Q3 | Trace backend — Tempo, Jaeger, Honeycomb, Datadog? | **Tempo.** Single docker image, native Grafana datasource, OTLP-in. Jaeger is fine but adds a second UI. Honeycomb/Datadog are SaaS — fine for production work but out of scope for a self-contained `docker-compose up` portfolio. |
| Q4 | All-Go or include TypeScript in V1? | **All-Go in V1.** TS lands in V2 stretch (port one service or add a tiny dashboard frontend) once the propagation story is proven. |
| Q5 | OTel SDK + collector, or SDK direct-to-backend? | **Collector.** The collector is the production-realistic shape (sampling, batching, multi-backend fan-out happen in one process), and V2's tail-sampling lesson lives there. |
| Q6 | DB driver — `pgx` native or `database/sql` + `pgx/stdlib`? | **`database/sql` + `pgx/stdlib`.** Required for `otelsql` interop in V2 (which is the F3 fix). Pure `pgx` would force `otelpgx` instead — fine but two-tracks; pick one. |
| Q7 | Where does the "another API" live? | **In-compose `enrichment-api` Go service.** Public APIs introduce flake; a sibling service keeps everything traced. |
| Q8 | RabbitMQ confirms / publisher acks in V1? | **No.** Skip publisher confirms; OBS-22 publishes blind. Adding confirms is a V2 fix only if duplicate-publish under crash becomes a documented chaos artifact. |
| Q9 | Deliberate-bug encoding — config flag or hardcoded? | **Hardcoded omission** (no `traceparent` inject/extract code at all). A config flag would muddy the V1→V2 diff; the goal is for the V2 PR to **add** propagation code, not flip a flag. |
| Q10 | One queue or two? | **Two** (`raw-events` + `enriched-events`). Two AMQP boundaries = two places trace context must be threaded; the chaos artifact is more visible on a tree with three orphaned subtrees than with two. |
| Q11 | Persistence — Postgres, MySQL, SQLite? | **Postgres.** `otelsql` works with all three; Postgres has the richest semantic-conventions support and is consistent with Build 3. |
| Q12 | Grafana datasource for Tempo — provisioning file or click-through? | **Provisioning YAML** under `grafana/provisioning/`. Click-through setup is fine for a tutorial but breaks `docker-compose up` reproducibility. |
| Q13 | V1 Grafana dashboard JSON, or just the Tempo trace explorer? | **Trace explorer only.** Pre-built dashboards belong to V2's RED/SLO surface; the absence of dashboards reinforces F4's "unanswerable from the dashboard" point. |
| Q14 | Grafana host port? | **`3030`.** `3000` collides with another local app on this dev box (also forced Build 4 off `3000`). Service host ports: **`intake-api 8090`** (container `8080`; host `8080` squatted by another local backend), `enrichment-api 8081`, RabbitMQ AMQP `5672` / mgmt UI `15672`, **Postgres `6432`** (container `5432`; host `5432` squatted by another local Postgres, same as Build 3), OTel collector `4317`, Tempo `3200`. |
| Q15 | Seed script — constant volume or Poisson burst? | **Steady stream at 1 req/s.** Matches the shape V2's RED dashboards will consume; saves rework. |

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
| 0.3     | 2026-05-05 | Steve Weiland | Reconciled OBS-26/44/45/64 with the implementation: producer + consumer spans **do** exist in V1 (otherwise the persister is invisible and the F1 evidence is asymmetric). The deliberate omission is purely traceparent inject/extract on AMQP. F1 row in §6 rewritten to describe the three concrete trees. |
