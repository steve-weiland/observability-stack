package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/steve-weiland/observability-stack/internal/amqpx"
	"github.com/steve-weiland/observability-stack/internal/event"
)

const testDelay = 50 * time.Millisecond

func run(t *testing.T, ctx context.Context, insert func(context.Context, event.Event) error, body string) (amqpx.Outcome, time.Duration) {
	t.Helper()
	var wg sync.WaitGroup
	h := newHandler(&wg, insert, testDelay)
	start := time.Now()
	out := h(ctx, amqp.Delivery{Body: []byte(body), MessageId: "m1"})
	return out, time.Since(start)
}

const goodBody = `{"eventId":"e1","source":"t","payload":{},"receivedAt":"2026-01-01T00:00:00Z","enrichment":{"tier":"gold","region":"us","fetchedAt":"2026-01-01T00:00:00Z"}}`

func TestHandlerSuccessAcks(t *testing.T) {
	out, _ := run(t, context.Background(), func(context.Context, event.Event) error { return nil }, goodBody)
	if out != amqpx.OutcomeAck {
		t.Fatalf("got %v, want ack", out)
	}
}

func TestHandlerParseErrorDrops(t *testing.T) {
	out, _ := run(t, context.Background(), func(context.Context, event.Event) error { return nil }, "not json")
	if out != amqpx.OutcomeNackDrop {
		t.Fatalf("got %v, want nack_drop", out)
	}
}

// The policy this file exists for: an insert failure requeues, but PACED —
// without the delay a DB outage redelivers at full speed across the whole
// prefetch window, flooding the telemetry pipeline with its own retries.
func TestHandlerInsertFailurePacesRequeue(t *testing.T) {
	out, elapsed := run(t, context.Background(), func(context.Context, event.Event) error { return errors.New("db down") }, goodBody)
	if out != amqpx.OutcomeNackRequeue {
		t.Fatalf("got %v, want nack_requeue", out)
	}
	if elapsed < testDelay {
		t.Fatalf("requeue returned in %v — not paced (want ≥ %v)", elapsed, testDelay)
	}
}

func TestHandlerShutdownSkipsThePause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out, elapsed := run(t, ctx, func(context.Context, event.Event) error { return errors.New("db down") }, goodBody)
	if out != amqpx.OutcomeNackRequeue {
		t.Fatalf("got %v, want nack_requeue", out)
	}
	if elapsed >= testDelay {
		t.Fatalf("cancelled ctx still paused %v — shutdown must not wait", elapsed)
	}
}
