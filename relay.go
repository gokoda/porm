package porm

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/gokoda/core/app"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/log"
	"github.com/gokoda/core/retry"
	"github.com/gokoda/plug/pg"
)

// Relay publishes outbox messages through an event.Publisher. It is an
// app.Component: add it to the app and it runs until shutdown.
//
// Guarantees: messages are published at least once (consumers should
// deduplicate by Message.ID) and in the order they were written. Only one
// replica relays at a time, chosen with a Postgres advisory lock; the
// others wait to take over. While the publisher fails with a retryable
// error the relay backs off and retries the same message, so later
// messages never overtake it. A message the publisher rejects as invalid
// (errs.KindInvalid, or any non-retryable kind) is marked failed
// (failed_at, last_error) and skipped; so is one that reaches the maximum
// number of attempts, if set.
type Relay struct {
	db     *pg.DB
	pub    event.Publisher
	o      relayOptions
	worker app.Component
}

type relayOptions struct {
	name        string
	interval    time.Duration
	batch       int
	maxAttempts int
	backoff     retry.Backoff
	retention   time.Duration
	lockRetry   time.Duration
	log         *slog.Logger
}

// RelayOption configures a Relay.
type RelayOption func(*relayOptions)

// WithInterval sets the longest the relay waits when the outbox is empty
// (default 5s). New messages wake it at once through LISTEN/NOTIFY; the
// interval is the fallback if a notification is missed.
func WithInterval(d time.Duration) RelayOption { return func(o *relayOptions) { o.interval = d } }

// WithBatchSize sets how many messages one transaction handles (default 100).
func WithBatchSize(n int) RelayOption { return func(o *relayOptions) { o.batch = n } }

// WithMaxAttempts marks a message failed after n retryable publish errors
// (default 0: retry until it succeeds).
func WithMaxAttempts(n int) RelayOption { return func(o *relayOptions) { o.maxAttempts = n } }

// WithBackoff sets the wait between failed publishes (default 1s doubling
// up to 1m).
func WithBackoff(b retry.Backoff) RelayOption { return func(o *relayOptions) { o.backoff = b } }

// WithRetention sets how long published messages are kept before they are
// deleted (default 72h; zero keeps them forever).
func WithRetention(d time.Duration) RelayOption { return func(o *relayOptions) { o.retention = d } }

// WithRelayLogger sets the logger (default: the app's logger from the start context).
func WithRelayLogger(l *slog.Logger) RelayOption { return func(o *relayOptions) { o.log = l } }

// WithRelayName sets the component name and the advisory lock key
// (default "outbox-relay"). Relays with the same name share one leader.
func WithRelayName(name string) RelayOption { return func(o *relayOptions) { o.name = name } }

// NewRelay returns a relay that publishes db's outbox through pub.
func NewRelay(db *pg.DB, pub event.Publisher, opts ...RelayOption) *Relay {
	o := relayOptions{
		name:      "outbox-relay",
		interval:  5 * time.Second,
		batch:     100,
		backoff:   retry.Backoff{Initial: time.Second, Max: time.Minute, Multiplier: 2, Jitter: 0.2},
		retention: 72 * time.Hour,
		lockRetry: 5 * time.Second,
	}
	for _, fn := range opts {
		fn(&o)
	}
	r := &Relay{db: db, pub: pub, o: o}
	r.worker = app.Worker(o.name, r.run)
	return r
}

// Name returns the component name.
func (r *Relay) Name() string { return r.o.name }

// Start starts relaying in the background.
func (r *Relay) Start(ctx context.Context) error { return r.worker.Start(ctx) }

// Stop stops relaying and waits for the current batch to finish.
func (r *Relay) Stop(ctx context.Context) error { return r.worker.Stop(ctx) }

func (r *Relay) logger(ctx context.Context) *slog.Logger {
	if r.o.log != nil {
		return r.o.log
	}
	return log.FromContext(ctx).With("component", r.o.name)
}

// run waits for leadership, then relays until ctx ends.
func (r *Relay) run(ctx context.Context) error {
	l := r.logger(ctx)
	for ctx.Err() == nil {
		release, ok, err := r.db.TryLock(ctx, "porm:"+r.o.name)
		if err != nil {
			l.Warn("cannot take the relay lock", "err", err)
		}
		if ok {
			l.Info("relaying the outbox")
			r.lead(ctx, l)
			release()
			continue
		}
		sleep(ctx, r.o.lockRetry)
	}
	return nil
}

// lead relays batches until ctx ends.
func (r *Relay) lead(ctx context.Context, l *slog.Logger) {
	wait := r.listen(ctx, l)
	defer wait.close()
	failures := 0
	var lastCleanup time.Time
	for ctx.Err() == nil {
		n, err := r.relayBatch(ctx, l)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			wait := r.o.backoff.Delay(failures)
			l.Warn("outbox publish failed; retrying", "err", err, "failures", failures, "retry_in", wait)
			sleep(ctx, wait)
			continue
		}
		failures = 0
		if r.o.retention > 0 && time.Since(lastCleanup) > time.Minute {
			if err := r.cleanup(ctx); err != nil && ctx.Err() == nil {
				l.Warn("outbox cleanup failed", "err", err)
			}
			lastCleanup = time.Now()
		}
		if n < r.o.batch {
			wait.next(ctx, r.o.interval)
		}
	}
}

// waiter waits for an outbox notification or the interval, whichever
// comes first. Without a listening connection it just sleeps.
type waiter struct {
	conn *pgxpool.Conn
}

// listen takes a connection and LISTENs on the outbox channel. If that
// fails, the relay falls back to polling.
func (r *Relay) listen(ctx context.Context, l *slog.Logger) *waiter {
	conn, err := r.db.Pool().Acquire(ctx)
	if err != nil {
		l.Warn("cannot listen for outbox notifications; polling", "err", err)
		return &waiter{}
	}
	if _, err := conn.Exec(ctx, "LISTEN "+outboxChannel); err != nil {
		conn.Release()
		l.Warn("cannot listen for outbox notifications; polling", "err", err)
		return &waiter{}
	}
	return &waiter{conn: conn}
}

func (w *waiter) next(ctx context.Context, max time.Duration) {
	if w.conn == nil {
		sleep(ctx, max)
		return
	}
	wctx, cancel := context.WithTimeout(ctx, max)
	defer cancel()
	_, err := w.conn.Conn().WaitForNotification(wctx)
	if err != nil && wctx.Err() == nil {
		// The connection broke: drop it and poll from now on.
		_ = w.conn.Conn().Close(context.Background())
		w.conn.Release()
		w.conn = nil
		sleep(ctx, max)
	}
}

func (w *waiter) close() {
	if w.conn != nil {
		_, _ = w.conn.Exec(context.Background(), "UNLISTEN *")
		w.conn.Release()
	}
}

type outboxRow struct {
	seq      int64
	attempts int
	msg      event.Message
}

// relayBatch publishes up to one batch in order, in one transaction. It
// returns how many rows it handled and the publish error that stopped it,
// if any; progress made before the error is committed.
func (r *Relay) relayBatch(ctx context.Context, l *slog.Logger) (int, error) {
	handled := 0
	var pubErr error
	err := r.db.Tx(ctx, func(ctx context.Context) error {
		rows, err := r.pending(ctx)
		if err != nil {
			return err
		}
		var published []int64
		for _, row := range rows {
			perr := r.pub.Publish(traceContext(ctx, row.msg.Headers), row.msg)
			if perr == nil {
				published = append(published, row.seq)
				handled++
				continue
			}
			attempts := row.attempts + 1
			if !retry.Retryable(perr) || (r.o.maxAttempts > 0 && attempts >= r.o.maxAttempts) {
				l.Error("outbox message failed permanently; skipping it",
					"id", row.msg.ID, "name", row.msg.Name, "attempts", attempts, "err", perr)
				if _, err := r.db.Exec(ctx, `UPDATE porm_outbox SET attempts = $2, last_error = $3, failed_at = now() WHERE seq = $1`,
					row.seq, attempts, perr.Error()); err != nil {
					return err
				}
				handled++
				continue
			}
			if _, err := r.db.Exec(ctx, `UPDATE porm_outbox SET attempts = $2, last_error = $3 WHERE seq = $1`,
				row.seq, attempts, perr.Error()); err != nil {
				return err
			}
			pubErr = perr
			break
		}
		if len(published) > 0 {
			if _, err := r.db.Exec(ctx, `UPDATE porm_outbox SET published_at = now() WHERE seq = ANY($1)`, published); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if handled > 0 {
		l.Debug("relayed outbox messages", "count", handled)
	}
	return handled, pubErr
}

func (r *Relay) pending(ctx context.Context) ([]outboxRow, error) {
	rows, err := r.db.Query(ctx, `SELECT seq, attempts, id, name, key, occurred_at, headers, data
		FROM porm_outbox WHERE published_at IS NULL AND failed_at IS NULL
		ORDER BY seq LIMIT $1 FOR UPDATE`, r.o.batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var row outboxRow
		var headers []byte
		m := &row.msg
		if err := rows.Scan(&row.seq, &row.attempts, &m.ID, &m.Name, &m.Key, &m.Time, &headers, &m.Data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(headers, &m.Headers); err != nil {
			return nil, err
		}
		if len(m.Headers) == 0 {
			m.Headers = nil
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *Relay) cleanup(ctx context.Context) error {
	_, err := r.db.Exec(ctx, `DELETE FROM porm_outbox WHERE published_at < $1`, time.Now().Add(-r.o.retention))
	return err
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
