// Package event defines the Event document that flows through the
// V1 pipeline: intake-api → raw-events → enricher → enriched-events →
// persister → Postgres. JSON tags match OBS-30/31/32/33 in spec.md.
package event

import (
	"encoding/json"
	"time"
)

// Event is the document at every hop. Before enrichment Enrichment is nil.
type Event struct {
	EventID    string          `json:"eventId"`
	Source     string          `json:"source"`
	Payload    json.RawMessage `json:"payload"`
	ReceivedAt time.Time       `json:"receivedAt"`
	Enrichment *Enrichment     `json:"enrichment,omitempty"`
}

// Enrichment is the canned metadata enrichment-api returns.
type Enrichment struct {
	Tier      string    `json:"tier"`
	Region    string    `json:"region"`
	FetchedAt time.Time `json:"fetchedAt"`
}
