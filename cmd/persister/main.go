// persister: AMQP consumer (enriched-events) → Postgres INSERT.
//
// Instrumentation:
//   - amqpx.Consume emits a consumer span parented on the upstream
//     publisher's context via traceparent extraction (V2 / PR 1 / OBS-101).
//   - pgstore.Open wraps the pgx driver with otelsql, so each INSERT
//     emits a db.exec child span under this consumer span
//     (V2 / PR 2 / OBS-110).
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/steve-weiland/observability-stack/internal/amqpx"
	"github.com/steve-weiland/observability-stack/internal/event"
	"github.com/steve-weiland/observability-stack/internal/logsx"
	"github.com/steve-weiland/observability-stack/internal/otelinit"
	"github.com/steve-weiland/observability-stack/internal/pgstore"
)

const serviceName = "persister"

func main() {
	rootCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	slog.SetDefault(logsx.Init(serviceName, "0.1.0"))

	shutdownTrace, err := otelinit.Init(rootCtx, serviceName, "0.1.0")
	if err != nil {
		log.Fatalf("otel init: %v", err)
	}
	defer func() { _ = shutdownTrace(context.Background()) }()

	amqpURL := envOr("AMQP_URL", "amqp://guest:guest@rabbitmq:5672/")
	pgURL := envOr("POSTGRES_URL", "postgres://obs:obs@postgres:5432/obs?sslmode=disable")

	db, err := openDBWithRetry(pgURL, 30*time.Second)
	if err != nil {
		log.Fatalf("postgres connect: %v", err)
	}
	defer db.Close()

	conn, ch, err := amqpx.Connect(amqpURL)
	if err != nil {
		log.Fatalf("amqp connect: %v", err)
	}
	defer conn.Close()
	defer ch.Close()
	if err := amqpx.DeclareTopology(ch); err != nil {
		log.Fatalf("declare topology: %v", err)
	}

	var wg sync.WaitGroup

	handler := newHandler(&wg, func(ctx context.Context, ev event.Event) error {
		return pgstore.InsertEvent(ctx, db, ev)
	}, requeueDelay)

	if err := amqpx.Consume(rootCtx, ch, amqpx.QueueEnrichedEvents, 10, "persister", handler); err != nil {
		log.Fatalf("consume: %v", err)
	}
	slog.Info("consuming", slog.String("queue", amqpx.QueueEnrichedEvents))

	<-rootCtx.Done()
	slog.Info("shutdown: cancelling consumer, waiting for in-flight messages")
	_ = ch.Cancel("persister", false)
	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(8 * time.Second):
		slog.Warn("shutdown: in-flight handlers exceeded 8s — exiting anyway")
	}
}

// requeueDelay paces redeliveries after an insert failure. A bare
// nack(requeue=true) redelivers immediately: with Postgres down, every
// in-flight message hot-spins at full speed, each cycle emitting an error
// span, metrics, and ERROR logs — the outage floods the telemetry pipeline
// this stack exists to demo. The pause bounds retries to ~1/s per prefetch
// slot while keeping OBS-65's no-data-loss requeue semantics.
const requeueDelay = 1 * time.Second

// newHandler builds the consumer handler; insert is injected for tests.
// Policy: unparseable body → nack_drop (DLQ); insert failure → paced
// nack_requeue (DB blips are transient, PK conflicts are already no-ops
// via ON CONFLICT DO NOTHING); success → ack.
func newHandler(wg *sync.WaitGroup, insert func(context.Context, event.Event) error, delay time.Duration) amqpx.Handler {
	return func(parent context.Context, d amqp.Delivery) amqpx.Outcome {
		wg.Add(1)
		defer wg.Done()
		ctx, cancel := context.WithTimeout(parent, 10*time.Second)
		defer cancel()

		var ev event.Event
		if err := json.Unmarshal(d.Body, &ev); err != nil {
			slog.ErrorContext(ctx, "parse error",
				slog.String("message_id", d.MessageId),
				slog.Any("error", err))
			return amqpx.OutcomeNackDrop
		}
		if err := insert(ctx, ev); err != nil {
			slog.ErrorContext(ctx, "insert failed",
				slog.String("event_id", ev.EventID),
				slog.Any("error", err))
			select {
			case <-time.After(delay):
			case <-ctx.Done(): // shutdown or timeout: requeue without the pause
			}
			return amqpx.OutcomeNackRequeue
		}
		slog.InfoContext(ctx, "event persisted",
			slog.String("event_id", ev.EventID),
			slog.String("source", ev.Source))
		return amqpx.OutcomeAck
	}
}

// openDBWithRetry retries Open + Ping for up to `total` because Postgres
// may not be ready when this service comes up — depends_on health checks
// in compose are sometimes flaky.
func openDBWithRetry(url string, total time.Duration) (*sql.DB, error) {
	deadline := time.Now().Add(total)
	var lastErr error
	for time.Now().Before(deadline) {
		db, err := pgstore.Open(url)
		if err == nil {
			return db, nil
		}
		lastErr = err
		slog.Warn("postgres not ready, retrying", slog.Any("error", err))
		time.Sleep(2 * time.Second)
	}
	return nil, lastErr
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
