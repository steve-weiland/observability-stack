package otelinit

import "testing"

// The standard OTEL_EXPORTER_OTLP_ENDPOINT form carries a scheme; gRPC
// wants bare host:port. Both forms must resolve to a dialable target.
func TestGrpcTarget(t *testing.T) {
	cases := map[string]string{
		"otel-collector:4317":         "otel-collector:4317",
		"http://otel-collector:4317":  "otel-collector:4317",
		"https://otel-collector:4317": "otel-collector:4317",
	}
	for in, want := range cases {
		if got := grpcTarget(in); got != want {
			t.Errorf("grpcTarget(%q) = %q, want %q", in, got, want)
		}
	}
}
