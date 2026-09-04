// intake-api: HTTP producer. POST /events → publish to raw-events.
//
// Instrumentation: otelhttp middleware on the HTTP handler; amqpx.Publish
// emits a producer span AND injects traceparent onto AMQP headers (V2 / PR 1
// closed F1 / OBS-100).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/steve-weiland/observability-stack/internal/amqpx"
	"github.com/steve-weiland/observability-stack/internal/event"
	"github.com/steve-weiland/observability-stack/internal/logsx"
	"github.com/steve-weiland/observability-stack/internal/otelinit"
)

const serviceName = "intake-api"

type intakeRequest struct {
	Source  string          `json:"source"`
	Payload json.RawMessage `json:"payload"`
}

type intakeResponse struct {
	EventID string `json:"eventId"`
}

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
	conn, ch, err := amqpx.Connect(amqpURL)
	if err != nil {
		log.Fatalf("amqp connect: %v", err)
	}
	defer conn.Close()
	defer ch.Close()
	if err := amqpx.DeclareTopology(ch); err != nil {
		log.Fatalf("declare topology: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		var req intakeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if !validSource(req.Source) {
			writeErr(w, http.StatusBadRequest, "source must match [A-Za-z0-9_-]{1,64}")
			return
		}
		if len(req.Payload) == 0 {
			writeErr(w, http.StatusBadRequest, "payload required")
			return
		}

		ev := event.Event{
			EventID:    uuid.NewString(),
			Source:     req.Source,
			Payload:    req.Payload,
			ReceivedAt: time.Now().UTC(),
		}
		body, err := json.Marshal(ev)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "marshal event")
			return
		}
		// amqpx.Publish injects traceparent onto Headers (V2 / OBS-100).
		if err := amqpx.Publish(r.Context(), ch, amqpx.QueueRawEvents, ev.EventID, body); err != nil {
			slog.ErrorContext(r.Context(), "publish failed",
				slog.String("event_id", ev.EventID),
				slog.Any("error", err))
			writeErr(w, http.StatusBadGateway, "publish failed")
			return
		}
		slog.InfoContext(r.Context(), "event accepted",
			slog.String("event_id", ev.EventID),
			slog.String("source", ev.Source))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(intakeResponse{EventID: ev.EventID})
	})

	addr := ":" + envOr("PORT", "8080")
	server := &http.Server{
		Addr:              addr,
		Handler:           otelhttp.NewHandler(mux, "intake-api.http"),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		slog.Info("listening", slog.String("addr", addr))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-rootCtx.Done()
	slog.Info("shutdown: draining HTTP server")
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	_ = server.Shutdown(stopCtx)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func validSource(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, c := range s {
		switch {
		case c >= 'A' && c <= 'Z',
			c >= 'a' && c <= 'z',
			c >= '0' && c <= '9',
			c == '_', c == '-':
		default:
			return false
		}
	}
	return !strings.Contains(s, " ")
}
