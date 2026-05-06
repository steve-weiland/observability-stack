// Package pgstore is the persister's tiny database layer.
//
// DELIBERATE V1 OMISSION: sql.Open("pgx", ...) — driver is NOT wrapped
// with otelsql or otelpgx. The persister's INSERT call site has no
// child span; whatever happens inside the driver is invisible. That's
// §6 F3; V2's diff replaces sql.Open with otelsql.Open here.
package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx" sql driver

	"github.com/steveweiland/observability-stack/internal/event"
)

// Open returns a *sql.DB connected to Postgres.
func Open(url string) (*sql.DB, error) {
	db, err := sql.Open("pgx", url)
	if err != nil {
		return nil, fmt.Errorf("sql open: %w", err)
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping: %w", err)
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
