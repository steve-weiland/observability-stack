// persister: AMQP consumer (enriched-events) → Postgres INSERT.
//
// Instrumentation:
//   - amqpx.Consume emits a consumer span parented on the upstream
//     publisher's context via traceparent extraction (V2 / PR 1 / OBS-101).
//   - The DB driver is still a plain sql.Open("pgx", ...) — no otelsql
//     wrapper (OBS-63), so the INSERT below is invisible inside the
//     consumer span (§6 F3). PR 2 closes that gap.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/steveweiland/observability-stack/internal/amqpx"
	"github.com/steveweiland/observability-stack/internal/event"
	"github.com/steveweiland/observability-stack/internal/otelinit"
	"github.com/steveweiland/observability-stack/internal/pgstore"
)

const serviceName = "persister"

func main() {
	rootCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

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

	handler := func(parent context.Context, d amqp.Delivery) {
		wg.Add(1)
		defer wg.Done()
		// `parent` carries the extracted trace context from d.Headers
		// (V2 / OBS-101). The INSERT inside pgstore.InsertEvent is still
		// uninstrumented (F3), so the consumer span has no children yet.
		ctx, cancel := context.WithTimeout(parent, 10*time.Second)
		defer cancel()

		var ev event.Event
		if err := json.Unmarshal(d.Body, &ev); err != nil {
			log.Printf("parse error messageId=%s err=%v", d.MessageId, err)
			_ = d.Nack(false, !d.Redelivered)
			return
		}
		if err := pgstore.InsertEvent(ctx, db, ev); err != nil {
			log.Printf("insert failed eventId=%s err=%v", ev.EventID, err)
			_ = d.Nack(false, true) // requeue — DB blip should retry (OBS-65)
			return
		}
		_ = d.Ack(false)
	}

	if err := amqpx.Consume(rootCtx, ch, amqpx.QueueEnrichedEvents, 10, "persister", handler); err != nil {
		log.Fatalf("consume: %v", err)
	}
	log.Println("persister consuming enriched-events")

	<-rootCtx.Done()
	log.Println("shutdown: cancelling consumer, waiting for in-flight messages")
	_ = ch.Cancel("persister", false)
	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(8 * time.Second):
		log.Println("shutdown: in-flight handlers exceeded 8s — exiting anyway")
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
		log.Printf("postgres not ready: %v — retrying", err)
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
