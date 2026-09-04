// enrichment-api: HTTP service returning canned enrichment data.
//
// V1 instrumentation: otelhttp middleware on the handler. The HTTP path
// DOES propagate context (the only path that does in V1 — every AMQP hop
// is broken). Configurable LATENCY_MS sleep used by §6 F2.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/steve-weiland/observability-stack/internal/event"
	"github.com/steve-weiland/observability-stack/internal/logsx"
	"github.com/steve-weiland/observability-stack/internal/otelinit"
)

const serviceName = "enrichment-api"

var (
	tiers   = []string{"gold", "silver", "bronze"}
	regions = []string{"us", "eu", "ap"}
)

func main() {
	rootCtx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	slog.SetDefault(logsx.Init(serviceName, "0.1.0"))

	shutdownTrace, err := otelinit.Init(rootCtx, serviceName, "0.1.0")
	if err != nil {
		log.Fatalf("otel init: %v", err)
	}
	defer func() { _ = shutdownTrace(context.Background()) }()

	latencyMS, _ := strconv.Atoi(envOr("LATENCY_MS", "0"))

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/enrich/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		eventID := strings.TrimPrefix(r.URL.Path, "/enrich/")
		if eventID == "" || strings.Contains(eventID, "/") {
			writeErr(w, http.StatusBadRequest, "missing eventId")
			return
		}
		// V3 PR 11: per-request latency injection via X-Latency-MS header
		// (Q31). Showcase script tags ~5% of events to push them past
		// the 500 ms tail-sampling threshold without rebuilding the
		// service. Header value parsed permissively; any unparseable
		// value falls back to the deployment-level LATENCY_MS.
		effectiveLatency := latencyMS
		if h := r.Header.Get("X-Latency-MS"); h != "" {
			if v, err := strconv.Atoi(h); err == nil && v >= 0 {
				effectiveLatency = v
			}
		}
		if effectiveLatency > 0 {
			select {
			case <-time.After(time.Duration(effectiveLatency) * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		enr := event.Enrichment{
			Tier:      tiers[hashIdx(eventID, len(tiers))],
			Region:    regions[hashIdx(eventID, len(regions))],
			FetchedAt: time.Now().UTC(),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(enr)
	})

	addr := ":" + envOr("PORT", "8081")
	server := &http.Server{
		Addr:              addr,
		Handler:           otelhttp.NewHandler(mux, "enrichment-api.http"),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		slog.Info("listening",
			slog.String("addr", addr),
			slog.Int("latency_ms", latencyMS))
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

// Deterministic eventId → index. Same eventId → same tier/region.
func hashIdx(s string, mod int) int {
	sum := sha256.Sum256([]byte(s))
	hex := hex.EncodeToString(sum[:4])
	n, _ := strconv.ParseInt(hex, 16, 64)
	if n < 0 {
		n = -n
	}
	return int(n) % mod
}
