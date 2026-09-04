// Package pgstore is the persister's tiny database layer.
//
// V2 (PR 2): the database/sql driver is wrapped with otelsql so every
// ExecContext/QueryContext emits a child span with db.system,
// db.statement (parameterized), and db.operation attributes. Closes
// §6 F3 — the persister consumer span now has a db.exec INSERT child.
//
// RegisterDBStatsMetrics arms async instruments on the global meter
// provider (OBS-111). They're a no-op until PR 3 wires up the metrics
// SDK; once it does, sql.DB.Stats() flows automatically without
// further changes here.
package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/XSAM/otelsql"
	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx" sql driver
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/steve-weiland/observability-stack/internal/event"
)

// Open returns a *sql.DB connected to Postgres.
// V2 / OBS-110: wrapped with otelsql for query-span instrumentation.
func Open(url string) (*sql.DB, error) {
	db, err := otelsql.Open("pgx", url,
		otelsql.WithAttributes(semconv.DBSystemPostgreSQL),
	)
	if err != nil {
		return nil, fmt.Errorf("sql open: %w", err)
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	if _, err := otelsql.RegisterDBStatsMetrics(db,
		otelsql.WithAttributes(semconv.DBSystemPostgreSQL),
	); err != nil {
		db.Close()
		return nil, fmt.Errorf("register db stats metrics: %w", err)
	}
	return db, nil
}

// InsertEvent writes a single fully-enriched event. PK conflict is a no-op
// — duplicate deliveries from RabbitMQ at-least-once shouldn't fail the
// consumer; idempotency at the DB layer is fine for V1.
func InsertEvent(ctx context.Context, db *sql.DB, e event.Event) error {
	if e.Enrichment == nil {
		return fmt.Errorf("event %s missing enrichment", e.EventID)
	}
	enrichJSON, err := json.Marshal(e.Enrichment)
	if err != nil {
		return fmt.Errorf("marshal enrichment: %w", err)
	}
	const q = `
		INSERT INTO events (event_id, source, payload, enrichment, received_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (event_id) DO NOTHING
	`
	if _, err := db.ExecContext(ctx, q,
		e.EventID, e.Source, []byte(e.Payload), enrichJSON, e.ReceivedAt,
	); err != nil {
		return fmt.Errorf("insert event: %w", err)
	}
	return nil
}
