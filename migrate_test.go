package porm

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/ids"
)

type slip struct {
	Net int64 `json:"net"`
}

type everything struct {
	ddd.Root
	name     string
	email    string `db:",unique"`
	status   string `db:",index"`
	count    int32
	small    int8
	ratio    float64
	ok       bool
	big      uint64
	note     *string
	paidAt   *time.Time
	raw      []byte
	doc      json.RawMessage
	slips    []slip
	tags     map[string]string
	address  slip
	ref      ids.ID
	amount   int64  `db:",type=numeric(20,2)"`
	disabled func() //nolint:unused // skipped: not storable
}

func TestColumnTypes(t *testing.T) {
	tbl := TableOf[everything](Index("status", "create_time"), UniqueIndex("name", "count"))
	if tbl.err != nil {
		t.Fatal(tbl.err)
	}
	defs, err := columnDefs(tbl.schema)
	if err != nil {
		t.Fatal(err)
	}
	got := createTable(tbl.name, defs)
	want := `CREATE TABLE IF NOT EXISTS "everythings" (
    "id" text COLLATE "C" PRIMARY KEY,
    "version" bigint NOT NULL,
    "create_time" timestamptz NOT NULL,
    "update_time" timestamptz NOT NULL,
    "delete_time" timestamptz,
    "name" text NOT NULL,
    "email" text NOT NULL,
    "status" text NOT NULL,
    "count" integer NOT NULL,
    "small" smallint NOT NULL,
    "ratio" double precision NOT NULL,
    "ok" boolean NOT NULL,
    "big" numeric(20) NOT NULL,
    "note" text,
    "paid_at" timestamptz,
    "raw" bytea,
    "doc" jsonb,
    "slips" jsonb,
    "tags" jsonb,
    "address" jsonb NOT NULL,
    "ref" text,
    "amount" numeric(20,2) NOT NULL
)`
	if got != want {
		t.Errorf("createTable =\n%s\nwant\n%s", got, want)
	}
	var idx []string
	for _, ix := range tbl.indexes {
		idx = append(idx, createIndex(tbl.name, ix))
	}
	wantIdx := []string{
		`CREATE UNIQUE INDEX IF NOT EXISTS "everythings_email_key" ON "everythings" ("email")`,
		`CREATE INDEX IF NOT EXISTS "everythings_status_idx" ON "everythings" ("status")`,
		`CREATE INDEX IF NOT EXISTS "everythings_status_create_time_idx" ON "everythings" ("status", "create_time")`,
		`CREATE UNIQUE INDEX IF NOT EXISTS "everythings_name_count_key" ON "everythings" ("name", "count")`,
	}
	if strings.Join(idx, "\n") != strings.Join(wantIdx, "\n") {
		t.Errorf("indexes =\n%s\nwant\n%s", strings.Join(idx, "\n"), strings.Join(wantIdx, "\n"))
	}
}

func TestAddColumnGetsZeroDefault(t *testing.T) {
	defs, err := columnDefs(TableOf[everything]().schema)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"name":        `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "name" text NOT NULL DEFAULT ''`,
		"count":       `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "count" integer NOT NULL DEFAULT 0`,
		"ok":          `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "ok" boolean NOT NULL DEFAULT false`,
		"create_time": `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "create_time" timestamptz NOT NULL DEFAULT '0001-01-01 00:00:00+00'`,
		"address":     `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "address" jsonb NOT NULL DEFAULT '{}'`,
		"note":        `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "note" text`,
		"amount":      `ALTER TABLE "everythings" ADD COLUMN IF NOT EXISTS "amount" numeric(20,2) NOT NULL DEFAULT 0`,
	}
	for _, d := range defs {
		if w, ok := want[d.name]; ok {
			if got := addColumn("everythings", d); got != w {
				t.Errorf("addColumn(%s) =\n%s\nwant\n%s", d.name, got, w)
			}
		}
	}
}

type schemaQualified struct {
	ID   string `db:"id,pk"`
	Kind string `db:"kind,index"`
}

func (schemaQualified) TableName() string { return "billing.invoices" }

func TestSchemaQualifiedTable(t *testing.T) {
	tbl := TableOf[schemaQualified]()
	if tbl.err != nil {
		t.Fatal(tbl.err)
	}
	ix := tbl.indexes[0]
	if ix.name != "invoices_kind_idx" || tbl.qualify(ix.name) != "billing.invoices_kind_idx" {
		t.Errorf("index name = %q, qualified %q", ix.name, tbl.qualify(ix.name))
	}
	if got := createIndex(tbl.name, ix); got != `CREATE INDEX IF NOT EXISTS "invoices_kind_idx" ON "billing"."invoices" ("kind")` {
		t.Errorf("createIndex = %s", got)
	}
}

type unmappable struct {
	ID string `db:"id,pk"`
	C  complex128
}

func TestTableErrors(t *testing.T) {
	if err := TableOf[everything](Index("nope")).err; err == nil || !strings.Contains(err.Error(), `unknown column "nope"`) {
		t.Errorf("unknown index column: %v", err)
	}
	if err := TableOf[everything](Index()).err; err == nil {
		t.Error("empty index: no error")
	}
	if _, err := columnDefs(TableOf[unmappable]().schema); err == nil || !strings.Contains(err.Error(), "type=") {
		t.Errorf("complex128: %v", err)
	}
}

func TestPlanSQL(t *testing.T) {
	p := &Plan{Statements: []string{"CREATE TABLE a (x int)", "CREATE INDEX b ON a (x)"}}
	if got := p.SQL(); got != "CREATE TABLE a (x int);\n\nCREATE INDEX b ON a (x);\n" {
		t.Errorf("SQL = %q", got)
	}
	if (&Plan{}).SQL() != "" {
		t.Error("empty plan should be empty SQL")
	}
}
