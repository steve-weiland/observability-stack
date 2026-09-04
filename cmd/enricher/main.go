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
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/steve-weiland/observability-stack/internal/amqpx"
	"github.com/steve-weiland/observability-stack/internal/event"
	"github.com/steve-weiland/observability-stack/internal/logsx"
	"github.com/steve-weiland/observability-stack/internal/otelinit"
)

const serviceName = "enricher"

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

	// transientOrTerminal: requeue once, drop on second failure.
	transientOrTerminal := func(d amqp.Delivery) amqpx.Outcome {
		if d.Redelivered {
			return amqpx.OutcomeNackDrop
		}
		return amqpx.OutcomeNackRequeue
	}

	handler := func(parent context.Context, d amqp.Delivery) amqpx.Outcome {
		wg.Add(1)
		defer wg.Done()
		ctx, cancel := context.WithTimeout(parent, 15*time.Second)
		defer cancel()

		var ev event.Event
		if err := json.Unmarshal(d.Body, &ev); err != nil {
			slog.ErrorContext(ctx, "parse error",
				slog.String("message_id", d.MessageId),
				slog.Any("error", err))
			// Bad JSON is terminal — straight to drop (V2 PR 4 routes to DLQ).
			return amqpx.OutcomeNackDrop
		}
		// V3 PR 11 / Q31: showcase tags some events as slow via
		// payload.slow=true. Forward as X-Latency-MS so enrichment-api
		// sleeps and the resulting trace passes the keep-slow tail-
		// sampling policy.
		var pld struct {
			Slow bool `json:"slow"`
		}
		_ = json.Unmarshal(ev.Payload, &pld)
		enr, err := callEnrichmentAPI(ctx, httpClient, enrichURL, ev.EventID, pld.Slow)
		if err != nil {
			slog.ErrorContext(ctx, "enrich call failed",
				slog.String("event_id", ev.EventID),
				slog.Any("error", err))
			return transientOrTerminal(d)
		}
		ev.Enrichment = enr
		body, err := json.Marshal(ev)
		if err != nil {
			slog.ErrorContext(ctx, "marshal enriched failed",
				slog.String("event_id", ev.EventID),
				slog.Any("error", err))
			return amqpx.OutcomeNackDrop
		}
		if err := amqpx.Publish(ctx, ch, amqpx.QueueEnrichedEvents, ev.EventID, body); err != nil {
			slog.ErrorContext(ctx, "publish enriched failed",
				slog.String("event_id", ev.EventID),
				slog.Any("error", err))
			return transientOrTerminal(d)
		}
		slog.InfoContext(ctx, "event enriched",
			slog.String("event_id", ev.EventID),
			slog.String("tier", enr.Tier),
			slog.String("region", enr.Region),
			slog.Bool("slow", pld.Slow))
		return amqpx.OutcomeAck
	}

	if err := amqpx.Consume(rootCtx, ch, amqpx.QueueRawEvents, 10, "enricher", handler); err != nil {
		log.Fatalf("consume: %v", err)
	}
	slog.Info("consuming", slog.String("queue", amqpx.QueueRawEvents))

	<-rootCtx.Done()
	slog.Info("shutdown: cancelling consumer, waiting for in-flight messages")
	_ = ch.Cancel("enricher", false)
	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()
	select {
	case <-doneCh:
	case <-time.After(8 * time.Second):
		slog.Warn("shutdown: in-flight handlers exceeded 8s — exiting anyway")
	}
}

func callEnrichmentAPI(ctx context.Context, c *http.Client, base, eventID string, slow bool) (*event.Enrichment, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/enrich/%s", base, eventID), nil)
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	if slow {
		req.Header.Set("X-Latency-MS", "600")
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
