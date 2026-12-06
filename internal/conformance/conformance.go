// Package conformance holds the tests every porm backend must pass. The
// memdb unit tests and the Postgres integration tests both run them, so the
// in-memory fake behaves like the real thing.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/porm"
)

// PayRun is a versioned aggregate.
type PayRun struct {
	ddd.Root
	Status    string    `db:"status"`
	Amount    int64     `db:"amount"`
	Note      *string   `db:"note"`
	CreatedAt time.Time `db:"created_at"`
}

// PayRunApproved is recorded by Approve.
type PayRunApproved struct {
	By string `json:"by"`
}

func (PayRunApproved) EventName() string { return "payrun.approved" }

// Approve moves a draft pay run to approved and records an event.
func (p *PayRun) Approve(by string) error {
	if p.Status != "draft" {
		return errs.Precondition("only draft pay runs can be approved")
	}
	p.Status = "approved"
	p.Record(PayRunApproved{By: by})
	return nil
}

// Employee has no version column.
type Employee struct {
	ID   string `db:"id,pk"`
	Name string `db:"name"`
}

// Schema is the DDL the Postgres run needs.
const Schema = `
CREATE TABLE pay_runs (
    id         text COLLATE "C" PRIMARY KEY,
    version    bigint NOT NULL,
    status     text NOT NULL,
    amount     bigint NOT NULL,
    note       text,
    created_at timestamptz NOT NULL
);
CREATE TABLE employees (
    id   text COLLATE "C" PRIMARY KEY,
    name text NOT NULL
);`

// Env is one backend under test, fresh for each call of New.
type Env struct {
	Tx        porm.Transactor
	PayRuns   *porm.Repo[PayRun]
	Employees *porm.Repo[Employee]
	Messages  func(t *testing.T) []event.Message
}

// Run runs every conformance test with a fresh Env per test.
func Run(t *testing.T, newEnv func(t *testing.T) Env) {
	tests := map[string]func(t *testing.T, e Env){
		"InsertFind":       testInsertFind,
		"Update":           testUpdate,
		"Upsert":           testUpsert,
		"Delete":           testDelete,
		"Save":             testSave,
		"SaveFailureKeeps": testSaveFailureKeepsState,
		"TxRollback":       testTxRollback,
		"Where":            testWhere,
		"FirstCountExists": testFirstCountExists,
		"Page":             testPage,
		"BadQueries":       testBadQueries,
	}
	for name, fn := range tests {
		t.Run(name, func(t *testing.T) { fn(t, newEnv(t)) })
	}
}

var base = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

func run(id string, status string, amount int64, minutes int) *PayRun {
	return &PayRun{Root: ddd.Root{ID: id}, Status: status, Amount: amount, CreatedAt: base.Add(time.Duration(minutes) * time.Minute)}
}

func wantKind(t *testing.T, err error, kind errs.Kind, what string) {
	t.Helper()
	if !errs.Is(err, kind) {
		t.Fatalf("%s: err = %v (kind %v), want %v", what, err, errs.KindOf(err), kind)
	}
}

func testInsertFind(t *testing.T, e Env) {
	ctx := context.Background()
	p := run("run_1", "draft", 100, 0)
	if err := e.PayRuns.Insert(ctx, p); err != nil {
		t.Fatal(err)
	}
	if p.Version != 1 {
		t.Errorf("version after insert = %d, want 1", p.Version)
	}
	got, err := e.PayRuns.Find(ctx, "run_1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "run_1" || got.Version != 1 || got.Amount != 100 || got.Note != nil || !got.CreatedAt.Equal(p.CreatedAt) {
		t.Errorf("found %+v", got)
	}
	dup := run("run_1", "draft", 1, 0)
	wantKind(t, e.PayRuns.Insert(ctx, dup), errs.KindConflict, "duplicate insert")
	if dup.Version != 0 {
		t.Errorf("failed insert should restore the version, got %d", dup.Version)
	}
	_, err = e.PayRuns.Find(ctx, "run_missing")
	wantKind(t, err, errs.KindNotFound, "find missing")
	if !porm.ErrNotFound(err) {
		t.Error("ErrNotFound should recognise it")
	}
}

func testUpdate(t *testing.T, e Env) {
	ctx := context.Background()
	p := run("run_1", "draft", 100, 0)
	if err := e.PayRuns.Insert(ctx, p); err != nil {
		t.Fatal(err)
	}
	stale, _ := e.PayRuns.Find(ctx, "run_1")

	note := "first"
	p.Note, p.Amount = &note, 150
	if err := e.PayRuns.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	if p.Version != 2 {
		t.Errorf("version after update = %d, want 2", p.Version)
	}
	got, _ := e.PayRuns.Find(ctx, "run_1")
	if got.Version != 2 || got.Amount != 150 || got.Note == nil || *got.Note != "first" {
		t.Errorf("after update: %+v", got)
	}

	stale.Amount = 1
	err := e.PayRuns.Update(ctx, stale)
	wantKind(t, err, errs.KindConflict, "stale update")
	if errs.Code(err) != "version_conflict" || stale.Version != 1 {
		t.Errorf("code = %s, stale version = %d", errs.Code(err), stale.Version)
	}
	wantKind(t, e.PayRuns.Update(ctx, run("run_missing", "draft", 1, 0)), errs.KindNotFound, "update missing")

	emp := &Employee{ID: "emp_1", Name: "Ada"}
	_ = e.Employees.Insert(ctx, emp)
	emp.Name = "Ada L."
	if err := e.Employees.Update(ctx, emp); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Employees.Find(ctx, "emp_1"); got.Name != "Ada L." {
		t.Errorf("unversioned update: %+v", got)
	}
	wantKind(t, e.Employees.Update(ctx, &Employee{ID: "emp_x"}), errs.KindNotFound, "unversioned update missing")
}

func testUpsert(t *testing.T, e Env) {
	ctx := context.Background()
	p := run("run_1", "draft", 100, 0)
	if err := e.PayRuns.Upsert(ctx, p); err != nil || p.Version != 1 {
		t.Fatalf("upsert new: v%d, %v", p.Version, err)
	}
	other := run("run_1", "approved", 200, 0) // no version check
	if err := e.PayRuns.Upsert(ctx, other); err != nil || other.Version != 2 {
		t.Fatalf("upsert existing: v%d, %v", other.Version, err)
	}
	if got, _ := e.PayRuns.Find(ctx, "run_1"); got.Status != "approved" || got.Version != 2 {
		t.Errorf("after upsert: %+v", got)
	}
	if err := e.Employees.Upsert(ctx, &Employee{ID: "emp_1", Name: "A"}); err != nil {
		t.Fatal(err)
	}
	if err := e.Employees.Upsert(ctx, &Employee{ID: "emp_1", Name: "B"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Employees.Find(ctx, "emp_1"); got.Name != "B" {
		t.Errorf("unversioned upsert: %+v", got)
	}
}

func testDelete(t *testing.T, e Env) {
	ctx := context.Background()
	_ = e.PayRuns.Insert(ctx, run("run_1", "draft", 1, 0))
	if err := e.PayRuns.Delete(ctx, "run_1"); err != nil {
		t.Fatal(err)
	}
	_, err := e.PayRuns.Find(ctx, "run_1")
	wantKind(t, err, errs.KindNotFound, "find deleted")
	wantKind(t, e.PayRuns.Delete(ctx, "run_1"), errs.KindNotFound, "delete missing")
}

func testSave(t *testing.T, e Env) {
	ctx := context.Background()
	p := run("run_1", "draft", 100, 0)
	if err := e.PayRuns.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	if p.Version != 1 {
		t.Errorf("save new: version %d", p.Version)
	}
	if err := p.Approve("ada"); err != nil {
		t.Fatal(err)
	}
	if err := e.PayRuns.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	if p.Version != 2 || len(p.Events()) != 0 {
		t.Errorf("after save: version %d, %d events left", p.Version, len(p.Events()))
	}
	msgs := e.Messages(t)
	if len(msgs) != 1 {
		t.Fatalf("outbox has %d messages, want 1", len(msgs))
	}
	m := msgs[0]
	if m.ID == "" || m.Name != "payrun.approved" || m.Key != "run_1" || string(m.Data) != `{"by":"ada"}` || m.Time.IsZero() {
		t.Errorf("message = %+v", m)
	}
	if err := e.Employees.Save(ctx, &Employee{ID: "emp_1", Name: "A"}); err != nil {
		t.Errorf("save of an unversioned non-aggregate: %v", err)
	}
}

func testSaveFailureKeepsState(t *testing.T, e Env) {
	ctx := context.Background()
	p := run("run_1", "draft", 100, 0)
	_ = e.PayRuns.Save(ctx, p)
	other, _ := e.PayRuns.Find(ctx, "run_1")
	other.Amount = 5
	_ = e.PayRuns.Save(ctx, other) // bumps the stored version

	_ = p.Approve("ada")
	err := e.PayRuns.Save(ctx, p)
	wantKind(t, err, errs.KindConflict, "save with stale version")
	if p.Version != 1 || len(p.Events()) != 1 {
		t.Errorf("failed save changed the aggregate: version %d, %d events", p.Version, len(p.Events()))
	}
	if n := len(e.Messages(t)); n != 0 {
		t.Errorf("failed save wrote %d messages", n)
	}
}

func testTxRollback(t *testing.T, e Env) {
	ctx := context.Background()
	boom := errors.New("boom")
	err := porm.Tx(ctx, e.Tx, func(ctx context.Context) error {
		p := run("run_1", "draft", 1, 0)
		if err := e.PayRuns.Save(ctx, p); err != nil {
			return err
		}
		_ = p.Approve("ada")
		if err := e.PayRuns.Save(ctx, p); err != nil {
			return err
		}
		if err := e.Employees.Insert(ctx, &Employee{ID: "emp_1", Name: "A"}); err != nil {
			return err
		}
		if _, err := e.PayRuns.Find(ctx, "run_1"); err != nil {
			return fmt.Errorf("own write not visible inside tx: %w", err)
		}
		return boom
	})
	if err != boom {
		t.Fatalf("Tx err = %v", err)
	}
	_, err = e.PayRuns.Find(ctx, "run_1")
	wantKind(t, err, errs.KindNotFound, "rolled back pay run")
	_, err = e.Employees.Find(ctx, "emp_1")
	wantKind(t, err, errs.KindNotFound, "rolled back employee")
	if n := len(e.Messages(t)); n != 0 {
		t.Errorf("rolled back tx left %d messages", n)
	}

	err = porm.Tx(ctx, e.Tx, func(ctx context.Context) error {
		return e.Employees.Insert(ctx, &Employee{ID: "emp_2", Name: "B"})
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Employees.Find(ctx, "emp_2"); err != nil {
		t.Errorf("committed row missing: %v", err)
	}
}

func seed(t *testing.T, e Env) {
	t.Helper()
	ctx := context.Background()
	note := "urgent"
	rows := []*PayRun{
		run("run_a", "draft", 100, 3),
		run("run_b", "draft", 300, 1),
		run("run_c", "approved", 200, 2),
		run("run_d", "paid", 400, 2), // same created_at as run_c: pk breaks the tie
		run("run_e", "draft", 500, 5),
		run("run_f", "approved", 50, 0),
		run("run_g", "draft", 700, 4),
	}
	rows[1].Note = &note
	for _, r := range rows {
		if err := e.PayRuns.Insert(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
}

func idsOf(rows []*PayRun) string {
	s := ""
	for _, r := range rows {
		s += r.ID[4:]
	}
	return s
}

func testWhere(t *testing.T, e Env) {
	seed(t, e)
	ctx := context.Background()
	q := func(name string, query *porm.Query[PayRun], want string) {
		t.Helper()
		rows, err := query.All(ctx)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := idsOf(rows); got != want {
			t.Errorf("%s = %s, want %s", name, got, want)
		}
	}
	r := e.PayRuns
	q("eq", r.Where("status = ?", "draft").Order("id"), "abeg")
	q("and+gt", r.Where("status = ? AND amount > ?", "draft", 200).Order("amount DESC"), "geb")
	q("two wheres", r.Where("status <> ?", "draft").Where("amount <= ?", 200).Order("id"), "cf")
	q("any", r.Where("id = ANY(?)", []string{"run_c", "run_a", "run_x"}).Order("id"), "ac")
	q("all", r.Where("status <> ALL(?)", []string{"draft", "paid"}).Order("created_at, id"), "fc")
	q("is null", r.Where("note IS NOT NULL"), "b")
	q("like", r.Where("id LIKE ?", "run\\_%").Where("status LIKE ?", "appr%").Order("id DESC"), "fc")
	q("time", r.Where("created_at >= ?", base.Add(4*time.Minute)).Order("created_at"), "ge")
	q("limit", r.Order("amount DESC").Limit(2), "ge")
}

func testFirstCountExists(t *testing.T, e Env) {
	seed(t, e)
	ctx := context.Background()
	first, err := e.PayRuns.Where("status = ?", "approved").Order("amount").First(ctx)
	if err != nil || first.ID != "run_f" {
		t.Fatalf("First = %v, %v", first, err)
	}
	_, err = e.PayRuns.Where("status = ?", "void").First(ctx)
	wantKind(t, err, errs.KindNotFound, "First with no match")

	n, err := e.PayRuns.Where("status = ?", "draft").Order("id").Limit(1).Count(ctx)
	if err != nil || n != 4 {
		t.Errorf("Count = %d, %v (order and limit must be ignored)", n, err)
	}
	if all, _ := e.PayRuns.Query().Count(ctx); all != 7 {
		t.Errorf("Count all = %d", all)
	}
	yes, err := e.PayRuns.Where("amount > ?", 600).Exists(ctx)
	no, _ := e.PayRuns.Where("amount > ?", 6000).Exists(ctx)
	if err != nil || !yes || no {
		t.Errorf("Exists = %v/%v, %v", yes, no, err)
	}
}

func testPage(t *testing.T, e Env) {
	seed(t, e)
	ctx := context.Background()
	q := e.PayRuns.Order("created_at DESC").Limit(3)
	var got string
	cursor := ""
	pages := 0
	for {
		page, err := q.After(cursor).Page(ctx)
		if cursor == "" {
			page, err = q.Page(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		pages++
		got += idsOf(page.Items) + "|"
		if page.Next == "" {
			break
		}
		cursor = page.Next
		if pages > 5 {
			t.Fatal("pagination does not end")
		}
	}
	// created_at DESC, then id ASC for the c/d tie
	if got != "ega|cdb|f|" {
		t.Errorf("pages = %s, want ega|cdb|f|", got)
	}
	filtered, err := e.PayRuns.Where("status = ?", "draft").Page(ctx)
	if err != nil || idsOf(filtered.Items) != "abeg" || filtered.Next != "" {
		t.Errorf("default page = %s, next %q, %v", idsOf(filtered.Items), filtered.Next, err)
	}
	asc, _ := e.PayRuns.Order("amount").Limit(2).Page(ctx)
	more, err := e.PayRuns.Order("amount").After(asc.Next).All(ctx)
	if err != nil || idsOf(asc.Items) != "fa" || idsOf(more) != "cbdeg" {
		t.Errorf("After with All = %s then %s, %v", idsOf(asc.Items), idsOf(more), err)
	}
}

func testBadQueries(t *testing.T, e Env) {
	ctx := context.Background()
	_, err := e.PayRuns.Order("amount; DROP TABLE pay_runs").All(ctx)
	wantKind(t, err, errs.KindInvalid, "bad order")
	_, err = e.PayRuns.Query().After("not-a-cursor").Page(ctx)
	wantKind(t, err, errs.KindInvalid, "bad cursor")
	if _, err := e.PayRuns.Where("status = ?").All(ctx); err == nil {
		t.Error("placeholder without argument should fail")
	}
}
