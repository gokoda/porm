package memdb

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/conformance"
)

func env(t *testing.T) conformance.Env {
	db := New()
	return conformance.Env{
		Tx:        db,
		PayRuns:   Repo[conformance.PayRun](db),
		Employees: Repo[conformance.Employee](db),
		Accounts:  Repo[conformance.Account](db),
		Messages:  func(*testing.T) []event.Message { return db.Messages() },
	}
}

func TestConformance(t *testing.T) { conformance.Run(t, env) }

func TestConformanceVia(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Env {
		db := New()
		return conformance.Env{
			Tx:        db,
			PayRuns:   Repo[conformance.PayRun](db, porm.Via[conformance.PayRunRecord]()),
			Employees: Repo[conformance.Employee](db, porm.Via[conformance.EmployeeRecord]()),
			Accounts:  Repo[conformance.Account](db, porm.Via[conformance.AccountRecord]()),
			Messages:  func(*testing.T) []event.Message { return db.Messages() },
		}
	})
}

var _ porm.Transactor = (*DB)(nil)

func TestUnsupportedConditionsSayWhy(t *testing.T) {
	e := env(t)
	ctx := context.Background()
	for _, cond := range []string{"status = ? OR amount > ?", "lower(status) = ?", "amount BETWEEN ? AND ?", "status IN (?)"} {
		_, err := e.PayRuns.Where(cond, "a", "b").All(ctx)
		if err == nil || !strings.Contains(err.Error(), "memdb") {
			t.Errorf("%q: err = %v", cond, err)
		}
	}
	if _, err := e.PayRuns.Where("nope = ?", 1).All(ctx); err == nil {
		t.Error("unknown column should fail")
	}
	if _, err := e.PayRuns.Where("id = ANY(?)", "not a slice").All(ctx); err == nil {
		t.Error("ANY without a slice should fail")
	}
	if _, err := e.PayRuns.Where("status = ?", "a", "extra").All(ctx); err == nil {
		t.Error("extra argument should fail")
	}
}

func TestParenthesesAndCase(t *testing.T) {
	e := env(t)
	ctx := context.Background()
	_ = e.PayRuns.Insert(ctx, conformance.NewPayRun("run_1", "draft", 5))
	rows, err := e.PayRuns.Where("(status = ?) and (amount >= ?)", "draft", 5).All(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows = %d, err = %v", len(rows), err)
	}
	if rows, _ := e.PayRuns.Where("status ILIKE ?", "DRA%").All(ctx); len(rows) != 1 {
		t.Error("ILIKE should ignore case")
	}
	if rows, _ := e.PayRuns.Where("status NOT LIKE ?", "dr%").All(ctx); len(rows) != 0 {
		t.Error("NOT LIKE")
	}
	if rows, _ := e.PayRuns.Where("note = ?", nil).All(ctx); len(rows) != 0 {
		t.Error("= NULL is never true")
	}
}

func TestFindConvertsKeyType(t *testing.T) {
	type item struct {
		N    int64  `db:"n,pk"`
		Name string `db:"name"`
	}
	db := New()
	r := Repo[item](db)
	ctx := context.Background()
	_ = r.Insert(ctx, &item{N: 7, Name: "x"})
	if got, err := r.Find(ctx, 7); err != nil || got.Name != "x" {
		t.Fatalf("Find(int) = %v, %v", got, err)
	}
	if _, err := r.Find(ctx, "seven"); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("wrong key type: %v", err)
	}
	if _, err := r.Find(ctx, nil); !errs.Is(err, errs.KindInvalid) {
		t.Errorf("nil key: %v", err)
	}
}

func TestStoredValuesAreCopies(t *testing.T) {
	e := env(t)
	ctx := context.Background()
	p := conformance.NewPayRun("run_1", "draft", 0)
	_ = e.PayRuns.Insert(ctx, p)
	p.SetStatus("changed after insert")
	got, _ := e.PayRuns.Find(ctx, "run_1")
	got.SetStatus("changed after find")
	again, _ := e.PayRuns.Find(ctx, "run_1")
	if again.Status() != "draft" {
		t.Errorf("stored value aliased: %q", again.Status())
	}
}

func TestPanicInTxRollsBack(t *testing.T) {
	db := New()
	r := Repo[conformance.Employee](db)
	ctx := context.Background()
	func() {
		defer func() { _ = recover() }()
		_ = db.Tx(ctx, func(ctx context.Context) error {
			_ = r.Insert(ctx, &conformance.Employee{ID: "emp_1"})
			panic("bug")
		})
	}()
	if _, err := r.Find(ctx, "emp_1"); !errs.Is(err, errs.KindNotFound) {
		t.Error("panicking tx was not rolled back")
	}
	if err := db.Tx(ctx, func(ctx context.Context) error { return nil }); err != nil {
		t.Errorf("lock not released after panic: %v", err)
	}
}

func TestConcurrentUse(t *testing.T) {
	db := New()
	r := Repo[conformance.Employee](db)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			id := "emp_" + string(rune('a'+i))
			_ = porm.Tx(ctx, db, func(ctx context.Context) error {
				return r.Insert(ctx, &conformance.Employee{ID: id})
			})
			_ = r.Upsert(ctx, &conformance.Employee{ID: id, Name: "x"})
			_, _ = r.Query().Count(ctx)
		})
	}
	wg.Wait()
	if n, _ := r.Query().Count(ctx); n != 20 {
		t.Errorf("count = %d", n)
	}
}

func TestMessagesAndClear(t *testing.T) {
	db := New()
	ctx := context.Background()
	p := conformance.NewPayRun("run_1", "draft", 0)
	r := Repo[conformance.PayRun](db)
	_ = r.Save(ctx, p)
	_ = p.Approve("ada")
	_ = r.Save(ctx, p)
	msgs := db.Messages()
	msgs[0].Name = "mutated"
	if db.Messages()[0].Name != "payrun.approved" {
		t.Error("Messages should return a copy")
	}
	db.ClearMessages()
	if len(db.Messages()) != 0 {
		t.Error("ClearMessages did not clear")
	}
}

type isoRun struct {
	ddd.Root
	Lines []isoLine
	Tags  map[string]string
	Note  *string
}

type isoLine struct{ Paid string }

type isoEvent struct{}

func (isoEvent) EventName() string { return "iso.changed" }

func TestRowsAreIsolated(t *testing.T) {
	db := New()
	repo := Repo[isoRun](db)
	ctx := context.Background()
	note := "n"
	r := &isoRun{Root: ddd.NewRoot("run_1"), Lines: []isoLine{{}}, Tags: map[string]string{"a": "1"}, Note: &note}
	r.Record(isoEvent{})
	if err := repo.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	r.Lines[0].Paid, r.Tags["a"], *r.Note = "caller", "caller", "caller"

	got, _ := repo.Find(ctx, "run_1")
	if got.Lines[0].Paid != "" || got.Tags["a"] != "1" || *got.Note != "n" {
		t.Fatalf("stored row shares memory with the saved value: %+v", got)
	}
	got.Lines[0].Paid = "unsaved"
	again, _ := repo.Find(ctx, "run_1")
	if again.Lines[0].Paid != "" {
		t.Error("a found row shares memory with the store")
	}
	if len(got.Events()) != 0 {
		t.Errorf("a found aggregate carries %d stale events", len(got.Events()))
	}
	if err := repo.Save(ctx, got); err != nil {
		t.Fatal(err)
	}
	if n := len(db.Messages()); n != 1 {
		t.Errorf("outbox has %d messages; saving a found aggregate must not repeat old events", n)
	}
	all, _ := repo.Query().All(ctx)
	all[0].Lines[0].Paid = "x"
	if again, _ := repo.Find(ctx, "run_1"); again.Lines[0].Paid != "unsaved" {
		t.Errorf("query results share memory with the store: %q", again.Lines[0].Paid)
	}
}
