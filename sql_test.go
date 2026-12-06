package porm

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/porm/internal/model"
)

type payRun struct {
	ddd.Root
	Status    string    `db:"status"`
	CreatedAt time.Time `db:"created_at"`
}

func schemaOf[T any](t *testing.T) *model.Schema {
	t.Helper()
	s, err := model.Of[T](true)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestBind(t *testing.T) {
	n := 2
	var args []any
	sql, err := bind(`status = ? AND note <> 'what?' AND "odd?col" = ? AND id = ANY(?)`, []any{"a", "b", []string{"x"}}, &n, &args)
	if err != nil {
		t.Fatal(err)
	}
	want := `status = $3 AND note <> 'what?' AND "odd?col" = $4 AND id = ANY($5)`
	if sql != want || n != 5 || len(args) != 3 {
		t.Errorf("sql = %s, n = %d, args = %v", sql, n, args)
	}
	for _, tc := range []struct {
		sql  string
		args []any
	}{
		{"a = ?", nil},
		{"a = ?", []any{1, 2}},
	} {
		n := 0
		var out []any
		if _, err := bind(tc.sql, tc.args, &n, &out); err == nil {
			t.Errorf("bind(%q, %v) should fail", tc.sql, tc.args)
		}
	}
}

func TestSelectSQL(t *testing.T) {
	s := schemaOf[payRun](t)
	order, _ := model.ParseOrder(s, "created_at DESC")
	sp := Spec{
		Where: []Cond{{SQL: "status = ?", Args: []any{"draft"}}, {SQL: "created_at > ?", Args: []any{time.Time{}}}},
		Order: model.WithPK(s, order),
		Limit: 51,
		After: []any{time.Time{}, "run_9"},
	}
	sql, args, err := selectSQL(s, sp, false)
	if err != nil {
		t.Fatal(err)
	}
	want := `SELECT "id", "version", "create_time", "update_time", "delete_time", "status", "created_at" FROM "pay_runs"` +
		` WHERE (status = $1) AND (created_at > $2) AND "delete_time" IS NULL` +
		` AND (("created_at" < $3) OR ("created_at" = $3 AND "id" > $4))` +
		` ORDER BY "created_at" DESC, "id" LIMIT 51`
	if sql != want {
		t.Errorf("sql =\n%s\nwant\n%s", sql, want)
	}
	if len(args) != 4 || args[0] != "draft" || args[3] != "run_9" {
		t.Errorf("args = %v", args)
	}

	count, cargs, err := selectSQL(s, Spec{Where: sp.Where[:1]}, true)
	if err != nil || count != `SELECT count(*) FROM "pay_runs" WHERE (status = $1) AND "delete_time" IS NULL` || len(cargs) != 1 {
		t.Errorf("count = %s, %v, %v", count, cargs, err)
	}
	bare, _, _ := selectSQL(s, Spec{}, false)
	if bare != `SELECT "id", "version", "create_time", "update_time", "delete_time", "status", "created_at" FROM "pay_runs" WHERE "delete_time" IS NULL` {
		t.Errorf("bare = %s", bare)
	}
	if _, _, err := selectSQL(s, Spec{Where: []Cond{{SQL: "a = ?"}}}, false); err == nil {
		t.Error("placeholder mismatch should fail")
	}
}

func TestIdentQuotesSchemaAndInjection(t *testing.T) {
	if got := ident("payroll.pay_runs"); got != `"payroll"."pay_runs"` {
		t.Errorf("ident = %s", got)
	}
	if got := ident(`x"; DROP TABLE y; --`); !strings.HasPrefix(got, `"x""; DROP`) {
		t.Errorf("ident did not escape quotes: %s", got)
	}
}

func TestRepoPanicsOnUnmappableModel(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("NewRepoWith should panic for a model without a pk")
		}
	}()
	type noPK struct{ Name string }
	NewRepoWith[noPK](nil)
}

func TestQueryIsImmutable(t *testing.T) {
	r := &Repo[payRun]{s: schemaOf[payRun](t)}
	base := r.Where("status = ?", "draft")
	a := base.Where("id = ?", "a").Limit(5)
	b := base.Order("id").After("x")
	if len(base.where) != 1 || base.limit != 0 || base.order != "" || base.after != "" {
		t.Errorf("base changed: %+v", base)
	}
	if len(a.where) != 2 || a.limit != 5 || len(b.where) != 1 || b.order != "id" {
		t.Errorf("a = %+v, b = %+v", a, b)
	}
	if !reflect.DeepEqual(r.Limit(3).limit, 3) || r.Order("id").order != "id" || r.Query().r != r {
		t.Error("Repo shortcuts")
	}
}

func TestSpecErrors(t *testing.T) {
	r := &Repo[payRun]{s: schemaOf[payRun](t)}
	if _, err := r.Order("nope").spec(false); err == nil {
		t.Error("unknown order column should fail")
	}
	if _, err := r.Query().After("garbage").spec(true); err == nil {
		t.Error("bad cursor should fail")
	}
	sp, err := r.Query().spec(true)
	if err != nil || len(sp.Order) != 1 || !sp.Order[0].Field.PK {
		t.Errorf("paging spec should order by pk: %+v, %v", sp, err)
	}
}
