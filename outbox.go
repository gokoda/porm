package porm

import (
	"context"

	"github.com/gokoda/core/event"
	"github.com/gokoda/plug/pg"
)

// OutboxTable is the table Save writes events to and the Relay publishes
// from. It lives in the connection's search_path (pg.Config.Schema).
const OutboxTable = "porm_outbox"

// outboxChannel is the LISTEN/NOTIFY channel that wakes the relay.
const outboxChannel = "porm_outbox"

// OutboxSQL creates the outbox table. Put it in a goose migration:
//
//	-- +goose Up
//	<OutboxSQL>
//	-- +goose Down
//	DROP TABLE porm_outbox;
//
// or call CreateOutbox at start-up.
const OutboxSQL = `CREATE TABLE IF NOT EXISTS porm_outbox (
    seq          bigserial PRIMARY KEY,
    id           text COLLATE "C" NOT NULL UNIQUE,
    name         text NOT NULL,
    key          text NOT NULL DEFAULT '',
    occurred_at  timestamptz NOT NULL,
    headers      jsonb NOT NULL DEFAULT '{}',
    data         bytea NOT NULL,
    attempts     integer NOT NULL DEFAULT 0,
    last_error   text,
    published_at timestamptz,
    failed_at    timestamptz
);
CREATE INDEX IF NOT EXISTS porm_outbox_pending ON porm_outbox (seq)
    WHERE published_at IS NULL AND failed_at IS NULL;
CREATE INDEX IF NOT EXISTS porm_outbox_published ON porm_outbox (published_at)
    WHERE published_at IS NOT NULL;`

// CreateOutbox creates the outbox table if it doesn't exist.
func CreateOutbox(ctx context.Context, db *pg.DB) error {
	_, err := db.Exec(ctx, OutboxSQL)
	return err
}

// AddToOutbox writes messages to the outbox, in the transaction in ctx if
// there is one, for events that don't come from a saved aggregate.
// Messages without an ID get one.
func AddToOutbox(ctx context.Context, db *pg.DB, msgs ...event.Message) error {
	return addMessages(ctx, db, msgs)
}
