package model

import (
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
)

type PayRun struct {
	ddd.Root
	Ref       string    `db:"ref"`
	NetMinor  int64     // untagged: net_minor
	CreatedAt time.Time `db:"created_at"`
	Notes     string    `db:"-"`
	internal  string    // unexported fields map too
	mu        sync.Mutex
	onChange  func()
}

type Payslip struct {
	Key  string `db:"key,pk"`
	Name string
}

func (Payslip) TableName() string { return "payroll.payslips" }

func TestSchemaOfAggregate(t *testing.T) {
	s, err := Of[PayRun](true)
	if err != nil {
		t.Fatal(err)
	}
	if s.Table != "pay_runs" {
		t.Errorf("Table = %s", s.Table)
	}
	if got := strings.Join(s.Columns(), ","); got != "id,version,create_time,update_time,delete_time,ref,net_minor,created_at,internal" {
		t.Errorf("Columns = %s", got)
	}
	if s.PK.Column != "id" || s.Version.Column != "version" || s.Created.Column != "create_time" ||
		s.Updated.Column != "update_time" || s.SoftDelete.Column != "delete_time" {
		t.Errorf("pk = %v, version = %v, created = %v, updated = %v, soft delete = %v", s.PK, s.Version, s.Created, s.Updated, s.SoftDelete)
	}
	p := &PayRun{Root: ddd.RestoreRoot("run_1", 3, time.Time{}, time.Time{}, nil), Ref: "R"}
	ptr := reflect.ValueOf(p)
	if s.Value(ptr, s.PK).Interface() != "run_1" || s.Value(ptr, s.Version).Interface() != int64(3) {
		t.Error("Value through embedded Root failed")
	}
	s.Value(ptr, s.Version).SetInt(4)
	s.Value(ptr, s.Column("internal")).SetString("set")
	if p.Version() != 4 || p.internal != "set" {
		t.Error("private fields must be settable")
	}
	*(s.Addr(ptr, s.Column("ref")).(*string)) = "R2"
	if p.Ref != "R2" {
		t.Error("Addr did not point at the field")
	}
	again, _ := Of[PayRun](true)
	if again != s {
		t.Error("schemas should be cached")
	}
}

func TestTableNameMethodAndTagPK(t *testing.T) {
	s, err := Of[Payslip](true)
	if err != nil {
		t.Fatal(err)
	}
	if s.Table != "payroll.payslips" || s.PK.Column != "key" || s.Version != nil {
		t.Errorf("schema = %+v", s)
	}
}

type noPK struct{ Name string }
type twoPK struct {
	A string `db:"a,pk"`
	B string `db:"b,pk"`
}
type badOpt struct {
	A string `db:"a,indexed"`
}
type dupCol struct {
	A string `db:"x"`
	B string `db:"x"`
}
type strVersion struct {
	ID string `db:"id,pk"`
	V  string `db:"v,version"`
}
type ptrEmbed struct {
	*ddd.Root
}
type empty struct{}

func TestSchemaErrors(t *testing.T) {
	if _, err := Of[noPK](false); err != nil {
		t.Errorf("no pk without requirePK: %v", err)
	}
	if _, err := Of[noPK](true); err == nil || !strings.Contains(err.Error(), "no primary key") {
		t.Errorf("no pk: %v", err)
	}
	for name, fn := range map[string]func() error{
		"two pk":      func() error { _, err := Of[twoPK](false); return err },
		"bad option":  func() error { _, err := Of[badOpt](false); return err },
		"dup column":  func() error { _, err := Of[dupCol](false); return err },
		"str version": func() error { _, err := Of[strVersion](false); return err },
		"ptr embed":   func() error { _, err := Of[ptrEmbed](false); return err },
		"empty":       func() error { _, err := Of[empty](false); return err },
		"not struct":  func() error { _, err := Of[int](false); return err },
	} {
		if err := fn(); err == nil {
			t.Errorf("%s: expected an error", name)
		}
		if err := fn(); err == nil {
			t.Errorf("%s: cached error lost", name)
		}
	}
}

func TestSnakeAndPlural(t *testing.T) {
	for in, want := range map[string]string{
		"ID": "id", "PayRun": "pay_run", "PayRunID": "pay_run_id", "HTTPCode": "http_code",
		"NetMinor": "net_minor", "Line2": "line2", "already_snake": "already_snake", "APIKeyV2": "api_key_v2",
	} {
		if got := Snake(in); got != want {
			t.Errorf("Snake(%s) = %s, want %s", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"pay_run": "pay_runs", "category": "categories", "status": "statuses", "box": "boxes",
		"batch": "batches", "day": "days", "employee": "employees",
	} {
		if got := Plural(in); got != want {
			t.Errorf("Plural(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestParseOrder(t *testing.T) {
	s, _ := Of[PayRun](true)
	o, err := ParseOrder(s, " created_at DESC , ref asc,net_minor")
	if err != nil {
		t.Fatal(err)
	}
	if len(o) != 3 || o[0].Field.Column != "created_at" || !o[0].Desc || o[1].Desc || o[2].Field.Column != "net_minor" {
		t.Errorf("order = %+v", o)
	}
	for _, bad := range []string{"nope", "ref; DROP TABLE x", "ref sideways", "lower(ref)", "ref DESC NULLS LAST"} {
		if _, err := ParseOrder(s, bad); err == nil {
			t.Errorf("ParseOrder(%q) should fail", bad)
		}
	}
	none, _ := ParseOrder(s, "")
	if len(none) != 0 {
		t.Error("empty order should parse to nothing")
	}
	withPK := WithPK(s, none)
	if len(withPK) != 1 || !withPK[0].Field.PK {
		t.Errorf("WithPK on empty = %+v", withPK)
	}
	full, _ := ParseOrder(s, "ref, id DESC")
	if len(WithPK(s, full)) != 2 {
		t.Error("WithPK should not add a pk that is already ordered on")
	}
}

func TestCursorRoundTrip(t *testing.T) {
	s, _ := Of[PayRun](true)
	order := WithPK(s, mustOrder(t, s, "created_at DESC, net_minor"))
	at := time.Date(2026, 12, 6, 10, 0, 0, 123456789, time.UTC)
	p := &PayRun{Root: ddd.NewRoot("run_9"), NetMinor: 42, CreatedAt: at}
	c, err := EncodeCursor(s, order, reflect.ValueOf(p))
	if err != nil {
		t.Fatal(err)
	}
	vals, err := DecodeCursor(order, c)
	if err != nil {
		t.Fatal(err)
	}
	if !vals[0].(time.Time).Equal(at) || vals[1].(int64) != 42 || vals[2].(string) != "run_9" {
		t.Errorf("vals = %#v", vals)
	}
	for _, bad := range []string{"!!", "e30", c[:len(c)-4]} {
		if _, err := DecodeCursor(order, bad); err != ErrBadCursor {
			t.Errorf("DecodeCursor(%q) err = %v", bad, err)
		}
	}
	short := order[:1]
	if _, err := DecodeCursor(short, c); err != ErrBadCursor {
		t.Error("cursor from a different order should be rejected")
	}
}

func mustOrder(t *testing.T, s *Schema, o string) []OrderBy {
	t.Helper()
	out, err := ParseOrder(s, o)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

type slip struct {
	ddd.Entity[string]
	net int64
}

// ddd's types carry no tags; porm knows their fields by type.
func TestKnowsDDDTypesWithoutTags(t *testing.T) {
	s, err := Of[PayRun](true)
	if err != nil {
		t.Fatal(err)
	}
	if s.PK.Column != "id" || s.Version.Column != "version" || s.Created.Column != "create_time" ||
		s.Updated.Column != "update_time" || s.SoftDelete.Column != "delete_time" || s.Column("events") != nil {
		t.Errorf("Root roles = pk %v, version %v, created %v, updated %v, soft delete %v", s.PK, s.Version, s.Created, s.Updated, s.SoftDelete)
	}
	e, err := Of[slip](true)
	if err != nil || e.PK.Column != "id" || e.PK.GoName != "id" {
		t.Errorf("Entity pk = %+v, %v", e, err)
	}
	if _, ok := KnownTag(reflect.TypeFor[slip](), "id"); ok {
		t.Error("KnownTag applies only to ddd's own types")
	}
}

func TestSplitOptionsKeepsParentheses(t *testing.T) {
	got := splitOptions("unique,type=numeric(20,2),index")
	if strings.Join(got, "|") != "unique|type=numeric(20,2)|index" {
		t.Errorf("splitOptions = %q", got)
	}
}
