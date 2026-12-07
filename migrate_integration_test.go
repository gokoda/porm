//go:build integration

package porm_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/ids"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/conformance"
)

func conformanceTables() []porm.Table {
	return []porm.Table{
		porm.TableOf[conformance.PayRun](porm.Index("status", "create_time")),
		porm.TableOf[conformance.Employee](),
		porm.TableOf[conformance.Account](),
		porm.Outbox(),
	}
}

// The conformance suite passes on tables porm created itself, and a
// second run has nothing left to do.
func TestIntegrationMigrateConformance(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Env {
		db := emptyDB(t)
		if err := porm.Migrate(context.Background(), db, conformanceTables()...); err != nil {
			t.Fatal(err)
		}
		return conformance.Env{
			Tx:        db,
			PayRuns:   porm.NewRepo[conformance.PayRun](db),
			Employees: porm.NewRepo[conformance.Employee](db),
			Accounts:  porm.NewRepo[conformance.Account](db),
			Messages:  func(t *testing.T) []event.Message { return outbox(t, db) },
		}
	})
}

func TestIntegrationMigrateIsIdempotent(t *testing.T) {
	ctx := context.Background()
	db := emptyDB(t)
	plan, err := porm.Diff(ctx, db, conformanceTables()...)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Statements) != 6 { // 3 tables, the outbox, 2 indexes
		t.Errorf("first plan has %d statements:\n%s", len(plan.Statements), plan.SQL())
	}
	for range 2 {
		if err := porm.Migrate(ctx, db, conformanceTables()...); err != nil {
			t.Fatal(err)
		}
	}
	if plan, err := porm.Diff(ctx, db, conformanceTables()...); err != nil || len(plan.Statements) != 0 || len(plan.Warnings) != 0 {
		t.Errorf("after Migrate: %v\n%s %v", err, plan.SQL(), plan.Warnings)
	}
}

// Hand-written tables (such as the conformance schema, written as goose
// SQL) need nothing more when they match the models.
func TestIntegrationMigrateAcceptsMatchingHandWrittenTables(t *testing.T) {
	ctx := context.Background()
	db := freshDB(t, false)
	plan, err := porm.Diff(ctx, db, conformanceTables()...)
	if err != nil {
		t.Fatal(err)
	}
	// Only the composite index is new; accounts.email's UNIQUE constraint
	// has the name porm would give it.
	if len(plan.Statements) != 1 || !strings.Contains(plan.Statements[0], "pay_runs_status_create_time_idx") {
		t.Errorf("plan:\n%s", plan.SQL())
	}
}

type slip struct {
	Net int64 `json:"net"`
}

// typesV1 and typesV2 are one table at two versions of the model.
type typesV1 struct {
	ID   string `db:"id,pk"`
	Name string `db:"name"`
}

func (typesV1) TableName() string { return "types" }

type typesV2 struct {
	ID      string            `db:"id,pk"`
	Name    string            `db:"name"`
	Count   int32             `db:"count"`
	Ok      bool              `db:"ok"`
	Big     uint64            `db:"big"`
	Ratio   float64           `db:"ratio"`
	Note    *string           `db:"note"`
	At      time.Time         `db:"at"`
	PaidAt  *time.Time        `db:"paid_at"`
	Raw     []byte            `db:"raw"`
	Doc     json.RawMessage   `db:"doc"`
	Slips   []slip            `db:"slips"`
	Tags    map[string]string `db:"tags"`
	Address slip              `db:"address"`
	Ref     ids.ID            `db:"ref"`
	Amount  int64             `db:"amount,type=numeric(20,2)"`
	Kind    string            `db:"kind,index"`
}

func (typesV2) TableName() string { return "types" }

func TestIntegrationMigrateAddsColumnsThatRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := emptyDB(t)
	if err := porm.Migrate(ctx, db, porm.TableOf[typesV1]()); err != nil {
		t.Fatal(err)
	}
	if err := porm.NewRepo[typesV1](db).Insert(ctx, &typesV1{ID: "old", Name: "before"}); err != nil {
		t.Fatal(err)
	}
	if err := porm.Migrate(ctx, db, porm.TableOf[typesV2]()); err != nil {
		t.Fatal(err)
	}
	repo := porm.NewRepo[typesV2](db)
	old, err := repo.Find(ctx, "old")
	if err != nil {
		t.Fatal(err)
	}
	if old.Name != "before" || old.Count != 0 || old.Slips != nil || !old.At.Equal(time.Time{}) {
		t.Errorf("existing row = %+v", old)
	}

	note := "hi"
	paid := time.Now().UTC().Truncate(time.Microsecond)
	full := &typesV2{
		ID: "new", Name: "n", Count: 7, Ok: true, Big: 1<<63 + 5, Ratio: 0.25, Note: &note,
		At: paid, PaidAt: &paid, Raw: []byte{1, 2}, Doc: json.RawMessage(`{"a": 1}`),
		Slips: []slip{{Net: 3}}, Tags: map[string]string{"k": "v"}, Address: slip{Net: 9},
		Ref: ids.MustParse(ids.New("ref")), Amount: 1234, Kind: "x",
	}
	empty := &typesV2{ID: "empty"}
	for _, m := range []*typesV2{full, empty} {
		if err := repo.Insert(ctx, m); err != nil {
			t.Fatalf("insert %s: %v", m.ID, err)
		}
		got, err := repo.Find(ctx, m.ID)
		if err != nil {
			t.Fatal(err)
		}
		got.At = got.At.UTC() // pgx returns times in the local zone
		if got.PaidAt != nil {
			*got.PaidAt = got.PaidAt.UTC()
		}
		if !reflect.DeepEqual(got, m) {
			t.Errorf("round trip of %s:\n got %+v\nwant %+v", m.ID, got, m)
		}
	}
}

func TestIntegrationMigrateRefusesConflicts(t *testing.T) {
	ctx := context.Background()
	db := emptyDB(t)
	if _, err := db.Exec(ctx, `CREATE TABLE types (id text PRIMARY KEY, name integer NOT NULL, note text NOT NULL, legacy text NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	plan, err := porm.Diff(ctx, db, porm.TableOf[typesV2]())
	if err == nil {
		t.Fatal("Diff: no error")
	}
	for _, want := range []string{"types.name is integer in the database but the model wants text", "types.note is NOT NULL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if len(plan.Warnings) != 1 || !strings.Contains(plan.Warnings[0], "types.legacy") {
		t.Errorf("warnings = %v", plan.Warnings)
	}
	if err := porm.Migrate(ctx, db, porm.TableOf[typesV2]()); err == nil {
		t.Fatal("Migrate: no error")
	}
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'types'`).Scan(&n); err != nil || n != 4 {
		t.Errorf("Migrate changed the table: %d columns, %v", n, err)
	}
}

// A domain type stored through a record: the record's table is created,
// and nested private state round-trips through jsonb.
func TestIntegrationViaMigrateAndRoundTrip(t *testing.T) {
	ctx := context.Background()
	db := emptyDB(t)
	if err := porm.Migrate(ctx, db, porm.TableOf[runRecord]()); err != nil {
		t.Fatal(err)
	}
	repo := porm.NewRepo[run](db, porm.Via[runRecord]())
	paid := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	r := newRun("run_1", "2026-12")
	r.lines = []line{{employee: "emp_1", net: money{1500, "SLE"}, paidAt: &paid}}
	r.totals = map[string]money{"SLE": {1500, "SLE"}}
	if err := repo.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Find(ctx, "run_1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Version() != 1 || got.period != "2026-12" || len(got.lines) != 1 || got.lines[0].net != (money{1500, "SLE"}) ||
		!got.lines[0].paidAt.Equal(paid) || got.totals["SLE"] != (money{1500, "SLE"}) || !got.CreateTime().Equal(r.CreateTime()) {
		t.Errorf("Find = %+v", got)
	}
	if err := repo.Save(ctx, newRun("run_2", "2026-12")); err == nil {
		t.Error("duplicate period: no conflict from the record's unique index")
	}
}

func TestIntegrationModuleAutoMigrate(t *testing.T) {
	t.Setenv("POSTGRES_URL", pgURL)
	t.Setenv("POSTGRES_SCHEMA", "auto_module_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub := &recorder{}
	u := &usesPort{ready: make(chan struct{})}
	svc := gokoda.New("payroll").
		Modules(
			pg.Module(),
			porm.Module(
				porm.WithRepo[conformance.PayRun](porm.Via[conformance.PayRunRecord](), porm.Index("status", "create_time")),
				porm.WithRelay(porm.WithInterval(50*time.Millisecond)),
				porm.AutoMigrate(),
			),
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
	p := conformance.NewPayRun("run_auto", "draft", 10)
	_ = p.Approve("ada")
	p.SetStatus("draft")
	if err := u.PayRuns.Save(ctx, p); err != nil {
		t.Fatal(err)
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
