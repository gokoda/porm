//go:build integration

package porm_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/gokoda/core/gokoda"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/retry"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/conformance"
)

var pgURL string

func TestMain(m *testing.M) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:17-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env:          map[string]string{"POSTGRES_USER": "gk", "POSTGRES_PASSWORD": "gk", "POSTGRES_DB": "gk"},
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres container:", err)
		os.Exit(1)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "5432/tcp")
	pgURL = fmt.Sprintf("postgres://gk:gk@%s:%s/gk?sslmode=disable", host, port.Port())
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

var schemaN atomic.Int64

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// freshDB opens a DB on a new schema holding the conformance tables and,
// unless withoutOutbox, the outbox.
func freshDB(t *testing.T, withoutOutbox bool) *pg.DB {
	t.Helper()
	ctx := context.Background()
	db := emptyDB(t)
	if _, err := db.Exec(ctx, conformance.Schema); err != nil {
		t.Fatal(err)
	}
	if !withoutOutbox {
		if err := porm.CreateOutbox(ctx, db); err != nil {
			t.Fatal(err)
		}
		if err := porm.CreateOutbox(ctx, db); err != nil {
			t.Fatalf("CreateOutbox should be idempotent: %v", err)
		}
	}
	return db
}

// emptyDB opens a DB on a new, empty schema.
func emptyDB(t *testing.T) *pg.DB {
	t.Helper()
	ctx := context.Background()
	schema := fmt.Sprintf("s%d", schemaN.Add(1))
	db, err := pg.Open(ctx, pg.Config{URL: pgURL, Schema: schema}, pg.WithLogger(quiet))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Stop(sctx)
	})
	if _, err := db.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	return db
}

func outbox(t *testing.T, db *pg.DB) []event.Message {
	t.Helper()
	type row struct {
		ID      string            `db:"id"`
		Name    string            `db:"name"`
		Key     string            `db:"key"`
		At      time.Time         `db:"occurred_at"`
		Headers map[string]string `db:"headers"`
		Data    []byte            `db:"data"`
	}
	rows, err := porm.Raw[row](context.Background(), db, `SELECT id, name, key, occurred_at, headers, data FROM porm_outbox ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]event.Message, len(rows))
	for i, r := range rows {
		if len(r.Headers) == 0 {
			r.Headers = nil
		}
		out[i] = event.Message{ID: r.ID, Name: r.Name, Key: r.Key, Time: r.At, Headers: r.Headers, Data: r.Data}
	}
	return out
}

func TestIntegrationConformance(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Env {
		db := freshDB(t, false)
		return conformance.Env{
			Tx:        db,
			PayRuns:   porm.NewRepo[conformance.PayRun](db),
			Employees: porm.NewRepo[conformance.Employee](db),
			Accounts:  porm.NewRepo[conformance.Account](db),
			Messages:  func(t *testing.T) []event.Message { return outbox(t, db) },
		}
	})
}

func TestIntegrationConformanceVia(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Env {
		db := freshDB(t, false)
		return conformance.Env{
			Tx:        db,
			PayRuns:   porm.NewRepo[conformance.PayRun](db, porm.Via[conformance.PayRunRecord]()),
			Employees: porm.NewRepo[conformance.Employee](db, porm.Via[conformance.EmployeeRecord]()),
			Accounts:  porm.NewRepo[conformance.Account](db, porm.Via[conformance.AccountRecord]()),
			Messages:  func(t *testing.T) []event.Message { return outbox(t, db) },
		}
	})
}

func TestIntegrationRaw(t *testing.T) {
	db := freshDB(t, false)
	ctx := context.Background()
	runs := porm.NewRepo[conformance.PayRun](db)
	for i, st := range []string{"draft", "draft", "paid"} {
		_ = runs.Insert(ctx, conformance.NewPayRun(fmt.Sprintf("run_%d", i), st, 0))
	}
	type total struct {
		Status string `db:"status"`
		N      int64  `db:"n"`
	}
	totals, err := porm.Raw[total](ctx, db, `SELECT status, count(*) AS n FROM pay_runs GROUP BY status ORDER BY status`)
	if err != nil {
		t.Fatal(err)
	}
	if len(totals) != 2 || totals[0].Status != "draft" || totals[0].N != 2 || totals[1].N != 1 {
		t.Errorf("totals = %+v", totals)
	}
	if _, err := porm.Raw[total](ctx, db, `SELECT status, count(*) AS n, 1 AS extra FROM pay_runs GROUP BY status`); err == nil {
		t.Error("an unmapped result column should fail")
	}
	err = db.Tx(ctx, func(ctx context.Context) error {
		_ = runs.Insert(ctx, conformance.NewPayRun("run_tx", "draft", 0))
		in, err := porm.Raw[total](ctx, db, `SELECT status, count(*) AS n FROM pay_runs WHERE status = $1 GROUP BY status`, "draft")
		if err != nil || in[0].N != 3 {
			return fmt.Errorf("Raw should see the tx's own write: %+v, %v", in, err)
		}
		return errors.New("rollback")
	})
	if err == nil || err.Error() != "rollback" {
		t.Error(err)
	}
}

func TestIntegrationMissingOutboxSaysHowToFix(t *testing.T) {
	db := freshDB(t, true)
	runs := porm.NewRepo[conformance.PayRun](db)
	p := conformance.NewPayRun("run_1", "draft", 0)
	_ = p.Approve("ada")
	err := runs.Save(context.Background(), p)
	if err == nil || !strings.Contains(err.Error(), "porm.OutboxSQL") {
		t.Fatalf("err = %v", err)
	}
	if _, err := runs.Find(context.Background(), "run_1"); !errs.Is(err, errs.KindNotFound) {
		t.Error("the aggregate should be rolled back with the failed outbox write")
	}
}

// recorder is an event.Publisher that records messages and can fail.
type recorder struct {
	mu   sync.Mutex
	got  []event.Message
	fail func(m event.Message) error
}

func (r *recorder) Publish(_ context.Context, msgs ...event.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range msgs {
		if r.fail != nil {
			if err := r.fail(m); err != nil {
				return err
			}
		}
		r.got = append(r.got, m)
	}
	return nil
}

func (r *recorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.got))
	for i, m := range r.got {
		out[i] = string(m.Data)
	}
	return out
}

func (r *recorder) messages() []event.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]event.Message(nil), r.got...)
}

func addN(t *testing.T, db *pg.DB, from, n int) {
	t.Helper()
	msgs := make([]event.Message, n)
	for i := range msgs {
		msgs[i] = event.Message{Name: "tick", Key: "k", Time: time.Now(), Data: []byte(fmt.Sprintf("%d", from+i)), Headers: map[string]string{"h": "v"}}
	}
	if err := porm.AddToOutbox(context.Background(), db, msgs...); err != nil {
		t.Fatal(err)
	}
}

func startRelay(t *testing.T, r *porm.Relay) {
	t.Helper()
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.Stop(sctx); err != nil {
			t.Errorf("relay stop: %v", err)
		}
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

var fastBackoff = porm.WithBackoff(retry.Backoff{Initial: 10 * time.Millisecond, Max: 50 * time.Millisecond})

func countWhere(t *testing.T, db *pg.DB, cond string) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRow(context.Background(), "SELECT count(*) FROM porm_outbox WHERE "+cond).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestIntegrationRelayPublishesInOrder(t *testing.T) {
	db := freshDB(t, false)
	pub := &recorder{}
	addN(t, db, 0, 250) // more than one batch
	startRelay(t, porm.NewRelay(db, pub, porm.WithInterval(10*time.Millisecond), porm.WithRelayLogger(quiet)))
	waitFor(t, "250 messages", func() bool { return len(pub.names()) == 250 })
	for i, n := range pub.names() {
		if n != fmt.Sprint(i) {
			t.Fatalf("message %d published as %s: out of order", i, n)
		}
	}
	if pub.got[0].Headers["h"] != "v" || pub.got[0].ID == "" {
		t.Errorf("message lost fields: %+v", pub.got[0])
	}
	waitFor(t, "published_at set", func() bool { return countWhere(t, db, "published_at IS NULL") == 0 })
}

func TestIntegrationRelayRetriesWithoutReordering(t *testing.T) {
	db := freshDB(t, false)
	var failures atomic.Int32
	pub := &recorder{fail: func(m event.Message) error {
		if string(m.Data) == "1" && failures.Add(1) <= 3 {
			return errs.Unavailable("broker down")
		}
		return nil
	}}
	addN(t, db, 0, 5)
	startRelay(t, porm.NewRelay(db, pub, porm.WithInterval(10*time.Millisecond), fastBackoff, porm.WithRelayLogger(quiet)))
	waitFor(t, "5 messages", func() bool { return len(pub.names()) == 5 })
	if got := strings.Join(pub.names(), ","); got != "0,1,2,3,4" {
		t.Errorf("published %s", got)
	}
	var attempts int
	_ = db.QueryRow(context.Background(), `SELECT attempts FROM porm_outbox WHERE data = '1'::bytea`).Scan(&attempts)
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
}

func TestIntegrationRelayDeadLettersInvalidAndMaxAttempts(t *testing.T) {
	db := freshDB(t, false)
	pub := &recorder{fail: func(m event.Message) error {
		switch string(m.Data) {
		case "1":
			return errs.Invalid("schema mismatch")
		case "3":
			return errs.Unavailable("always down")
		}
		return nil
	}}
	addN(t, db, 0, 5)
	startRelay(t, porm.NewRelay(db, pub, porm.WithInterval(10*time.Millisecond), fastBackoff,
		porm.WithMaxAttempts(3), porm.WithRelayLogger(quiet)))
	waitFor(t, "4 messages handled", func() bool { return len(pub.names()) == 3 && countWhere(t, db, "failed_at IS NOT NULL") == 2 })
	if got := strings.Join(pub.names(), ","); got != "0,2,4" {
		t.Errorf("published %s", got)
	}
	var lastErr string
	_ = db.QueryRow(context.Background(), `SELECT last_error FROM porm_outbox WHERE data = '1'::bytea`).Scan(&lastErr)
	if !strings.Contains(lastErr, "schema mismatch") {
		t.Errorf("last_error = %q", lastErr)
	}
}

func TestIntegrationRelaySingleLeader(t *testing.T) {
	db := freshDB(t, false)
	pub := &recorder{}
	opts := []porm.RelayOption{porm.WithInterval(5 * time.Millisecond), porm.WithRelayLogger(quiet)}
	startRelay(t, porm.NewRelay(db, pub, opts...))
	startRelay(t, porm.NewRelay(db, pub, opts...))
	for i := range 10 {
		addN(t, db, i*20, 20)
		time.Sleep(5 * time.Millisecond)
	}
	waitFor(t, "200 messages", func() bool { return len(pub.names()) >= 200 })
	time.Sleep(100 * time.Millisecond)
	names := pub.names()
	if len(names) != 200 {
		t.Fatalf("published %d messages, want exactly 200 (duplicates mean two leaders)", len(names))
	}
	for i, n := range names {
		if n != fmt.Sprint(i) {
			t.Fatalf("out of order at %d: %s", i, n)
		}
	}
}

func TestIntegrationRelayCleansUp(t *testing.T) {
	db := freshDB(t, false)
	addN(t, db, 0, 3)
	startRelay(t, porm.NewRelay(db, &recorder{}, porm.WithInterval(10*time.Millisecond),
		porm.WithRetention(time.Nanosecond), porm.WithRelayLogger(quiet)))
	waitFor(t, "published rows deleted", func() bool { return countWhere(t, db, "true") == 0 })
}

func TestIntegrationRelayWakesOnNotify(t *testing.T) {
	db := freshDB(t, false)
	pub := &recorder{}
	// A long poll interval: only LISTEN/NOTIFY can make delivery fast.
	startRelay(t, porm.NewRelay(db, pub, porm.WithInterval(30*time.Second), porm.WithRelayLogger(quiet)))
	time.Sleep(300 * time.Millisecond) // let it take the lock and start listening
	start := time.Now()
	runs := porm.NewRepo[conformance.PayRun](db)
	p := conformance.NewPayRun("run_n", "draft", 0)
	_ = p.Approve("ada")
	if err := runs.Save(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "notified delivery", func() bool { return len(pub.names()) == 1 })
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("delivery took %v; the relay should wake on NOTIFY", d)
	}
}

// A repository adapter as services write them: the domain's port,
// implemented by embedding the injected *porm.Repo.
type payRunPort interface {
	Save(ctx context.Context, p *conformance.PayRun) error
	Draft(ctx context.Context) ([]*conformance.PayRun, error)
}

type payRunAdapter struct{ *porm.Repo[conformance.PayRun] }

func (r *payRunAdapter) Draft(ctx context.Context) ([]*conformance.PayRun, error) {
	return r.Where("status = ?", "draft").All(ctx)
}

type usesPort struct {
	PayRuns payRunPort
	ready   chan struct{}
}

func (u *usesPort) Name() string                { return "uses-port" }
func (u *usesPort) Start(context.Context) error { close(u.ready); return nil }
func (u *usesPort) Stop(context.Context) error  { return nil }

func TestIntegrationModule(t *testing.T) {
	t.Setenv("POSTGRES_URL", pgURL)
	t.Setenv("POSTGRES_SCHEMA", "module_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	migrations := fstest.MapFS{"00001_init.sql": {Data: []byte("-- +goose Up\n" + conformance.Schema + "\n" + porm.OutboxSQL + "\n")}}
	pub := &recorder{}
	u := &usesPort{ready: make(chan struct{})}
	svc := gokoda.New("payroll").
		Modules(
			pg.Module(pg.WithMigrations(migrations)),
			porm.Module(porm.WithRepo[conformance.PayRun](), porm.WithRelay(porm.WithInterval(50*time.Millisecond))),
		).
		Bind(func(b *gokoda.Binder) {
			gokoda.Supply[event.Publisher](b, pub)
			gokoda.Bind[payRunPort](b, &payRunAdapter{})
			b.Use(u)
		})
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	select {
	case <-u.ready:
	case err := <-done:
		t.Fatalf("service stopped: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("service did not start")
	}
	p := conformance.NewPayRun("run_m", "draft", 10)
	_ = p.Approve("ada")
	p.SetStatus("draft")
	if err := u.PayRuns.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	if drafts, err := u.PayRuns.Draft(ctx); err != nil || len(drafts) != 1 {
		t.Errorf("Draft = %v, %v", drafts, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(pub.messages()) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := pub.messages(); len(got) != 1 || got[0].Name != "payrun.approved" {
		t.Errorf("relayed = %+v", got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
