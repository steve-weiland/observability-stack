// enricher: AMQP consumer (raw-events) → HTTP GET enrichment-api → AMQP publish (enriched-events).
//
// Instrumentation:
//   - otelhttp.NewTransport on the HTTP client → outbound spans propagate to enrichment-api.
//   - amqpx.Consume emits a consumer span and extracts traceparent from
//     delivery.Headers (V2 / PR 1 / OBS-101) — handler ctx is parented on
//     intake-api's publisher span.
//   - amqpx.Publish on the outbound side emits a producer span and injects
//     traceparent onto Headers (V2 / OBS-100) — persister's consumer span
//     becomes the next link in the same trace.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/steveweiland/observability-stack/internal/amqpx"
	"github.com/steveweiland/observability-stack/internal/event"
	"github.com/steveweiland/observability-stack/internal/otelinit"
)

const serviceName = "enricher"

func main() {
	rootCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	shutdownTrace, err := otelinit.Init(rootCtx, serviceName, "0.1.0")
	if err != nil {
		log.Fatalf("otel init: %v", err)
	}
	defer func() { _ = shutdownTrace(context.Background()) }()

	amqpURL := envOr("AMQP_URL", "amqp://guest:guest@rabbitmq:5672/")
	enrichURL := strings.TrimRight(envOr("ENRICHMENT_API_URL", "http://enrichment-api:8081"), "/")

	conn, ch, err := amqpx.Connect(amqpURL)
	if err != nil {
		log.Fatalf("amqp connect: %v", err)
	}
	defer conn.Close()
	defer ch.Close()
	if err := amqpx.DeclareTopology(ch); err != nil {
		log.Fatalf("declare topology: %v", err)
	}

	httpClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: otelhttp.NewTransport(http.DefaultTransport),
	}

	var wg sync.WaitGroup

	handler := func(parent context.Context, d amqp.Delivery) {
		wg.Add(1)
		defer wg.Done()
		// `parent` already carries the extracted trace context from
		// d.Headers — amqpx.Consume did the Extract before invoking us
		// (V2 / OBS-101). The HTTP client and outbound Publish below
		// inherit it transparently.
		ctx, cancel := context.WithTimeout(parent, 15*time.Second)
		defer cancel()

		var ev event.Event
		if err := json.Unmarshal(d.Body, &ev); err != nil {
			log.Printf("parse error messageId=%s err=%v — dropping", d.MessageId, err)
			// Bad JSON: requeue=true on first try, requeue=false on second (OBS-46).
			// Without redelivered tracking we just drop on first bad parse — the V1
			// poison-message bug shows up as "message vanishes silently" (§6 F5).
			_ = d.Nack(false, !d.Redelivered)
			return
		}
		enr, err := callEnrichmentAPI(ctx, httpClient, enrichURL, ev.EventID)
		if err != nil {
			log.Printf("enrich call failed eventId=%s err=%v requeue=%v", ev.EventID, err, !d.Redelivered)
			_ = d.Nack(false, !d.Redelivered)
			return
		}
		ev.Enrichment = enr
		body, err := json.Marshal(ev)
		if err != nil {
			log.Printf("marshal enriched failed eventId=%s err=%v", ev.EventID, err)
			_ = d.Nack(false, false)
			return
		}
		if err := amqpx.Publish(ctx, ch, amqpx.QueueEnrichedEvents, ev.EventID, body); err != nil {
			log.Printf("publish enriched failed eventId=%s err=%v", ev.EventID, err)
			_ = d.Nack(false, !d.Redelivered)
			return
		}
		_ = d.Ack(false)
	}

	if err := amqpx.Consume(rootCtx, ch, amqpx.QueueRawEvents, 10, "enricher", handler); err != nil {
		log.Fatalf("consume: %v", err)
	}
	log.Println("enricher consuming raw-events")

	<-rootCtx.Done()
	log.Println("shutdown: cancelling consumer, waiting for in-flight messages")
	_ = ch.Cancel("enricher", false)
	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(8 * time.Second):
		log.Println("shutdown: in-flight handlers exceeded 8s — exiting anyway")
	}
}

func callEnrichmentAPI(ctx context.Context, c *http.Client, base, eventID string) (*event.Enrichment, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/enrich/%s", base, eventID), nil)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("enrichment status=%d body=%s", resp.StatusCode, string(body))
	}
	var enr event.Enrichment
	if err := json.NewDecoder(resp.Body).Decode(&enr); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return &enr, nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
