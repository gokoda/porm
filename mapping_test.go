package porm_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/memdb"
)

// The domain: private state, no tags, no porm.

type status string

type money struct {
	minor    int64
	currency string
}

type line struct {
	employee string
	net      money
	paidAt   *time.Time
}

type run struct {
	ddd.Root
	period string
	status status
	lines  []line
	totals map[string]money
	note   *string
	labels [2]string
}

func newRun(id, period string) *run {
	return &run{Root: ddd.NewRoot(id), period: period, status: "draft"}
}

// The records: the database shape.

type moneyRecord struct {
	Minor    int64
	Currency string
}

type lineRecord struct {
	Employee string
	Net      moneyRecord
	PaidAt   *time.Time
}

type runRecord struct {
	porm.Aggregate
	Period string `db:",unique"`
	Status string `db:",index"`
	Lines  []lineRecord
	Totals map[string]moneyRecord
	Note   *string
	Labels [2]string
}

func (runRecord) TableName() string { return "runs" }

func TestViaRoundTripsPrivateNestedState(t *testing.T) {
	ctx := context.Background()
	repo := memdb.Repo[run](memdb.New(), porm.Via[runRecord]())
	paid := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	note := "first"
	r := newRun("run_1", "2026-12")
	r.lines = []line{{employee: "emp_1", net: money{1500, "SLE"}, paidAt: &paid}, {employee: "emp_2", net: money{900, "SLE"}}}
	r.totals = map[string]money{"SLE": {2400, "SLE"}}
	r.note = &note
	r.labels = [2]string{"a", "b"}
	if err := repo.Save(ctx, r); err != nil {
		t.Fatal(err)
	}
	if r.Version() != 1 || r.CreateTime().IsZero() || r.UpdateTime().IsZero() {
		t.Errorf("Save didn't set the domain's version and times: %d %v %v", r.Version(), r.CreateTime(), r.UpdateTime())
	}

	// Changing the domain after the save doesn't reach the stored row.
	r.lines[0].net.minor = 1
	*r.note = "changed"
	r.totals["SLE"] = money{}

	got, err := repo.Find(ctx, "run_1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != "run_1" || got.Version() != 1 || got.period != "2026-12" || got.status != "draft" || !got.CreateTime().Equal(r.CreateTime()) {
		t.Errorf("root and scalars = %+v", got)
	}
	if len(got.lines) != 2 || got.lines[0].net != (money{1500, "SLE"}) || got.lines[0].paidAt == nil || !got.lines[0].paidAt.Equal(paid) || got.lines[1].paidAt != nil {
		t.Errorf("lines = %+v", got.lines)
	}
	if got.totals["SLE"] != (money{2400, "SLE"}) || got.note == nil || *got.note != "first" || got.labels != [2]string{"a", "b"} {
		t.Errorf("totals, note, labels = %v %v %v", got.totals, got.note, got.labels)
	}

	// Queries name the record's columns and return domain values.
	got.status = "approved"
	if err := repo.Save(ctx, got); err != nil || got.Version() != 2 {
		t.Fatalf("second save: %v, version %d", err, got.Version())
	}
	approved, err := repo.Where("status = ?", "approved").Order("period DESC").All(ctx)
	if err != nil || len(approved) != 1 || approved[0].status != "approved" {
		t.Errorf("Where = %v, %v", approved, err)
	}
	stale := newRun("run_1", "2026-12")
	stale.Root = ddd.RestoreRoot("run_1", 1, r.CreateTime(), r.UpdateTime(), nil)
	if err := repo.Save(ctx, stale); err == nil {
		t.Error("stale save: no version conflict")
	}
}

func TestViaPagesWithRecordColumns(t *testing.T) {
	ctx := context.Background()
	repo := memdb.Repo[run](memdb.New(), porm.Via[runRecord]())
	for _, p := range []string{"2026-01", "2026-02", "2026-03"} {
		if err := repo.Save(ctx, newRun("run_"+p, p)); err != nil {
			t.Fatal(err)
		}
	}
	page, err := repo.Order("period DESC").Limit(2).Page(ctx)
	if err != nil || len(page.Items) != 2 || page.Next == "" {
		t.Fatalf("page 1 = %+v, %v", page, err)
	}
	rest, err := repo.Order("period DESC").Limit(2).After(page.Next).Page(ctx)
	if err != nil || len(rest.Items) != 1 || rest.Items[0].period != "2026-01" || rest.Next != "" {
		t.Errorf("page 2 = %+v, %v", rest, err)
	}
}

// Hooks handle shapes that don't line up: one domain value split over two
// columns.

type salary struct {
	minor    int64
	currency string
}

type worker struct {
	ddd.Root
	name string
	pay  salary
}

func (w *worker) restorePay(minor int64, currency string) { w.pay = salary{minor, currency} }

type workerRecord struct {
	porm.Aggregate
	Name        string
	PayMinor    int64
	PayCurrency string
}

func (workerRecord) TableName() string { return "workers" }

func (r *workerRecord) FromDomain(w *worker) error {
	if w.pay.currency == "" {
		return errors.New("no currency")
	}
	r.PayMinor, r.PayCurrency = w.pay.minor, w.pay.currency
	return nil
}

func (r *workerRecord) ToDomain(w *worker) { w.restorePay(r.PayMinor, r.PayCurrency) }

func TestViaHooksFillWhatNamesDont(t *testing.T) {
	ctx := context.Background()
	repo := memdb.Repo[worker](memdb.New(), porm.Via[workerRecord]())
	w := &worker{Root: ddd.NewRoot("w_1"), name: "Ada", pay: salary{5000, "SLE"}}
	if err := repo.Save(ctx, w); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Find(ctx, "w_1")
	if err != nil || got.name != "Ada" || got.pay != (salary{5000, "SLE"}) {
		t.Errorf("Find = %+v, %v", got, err)
	}
	if n, _ := repo.Where("pay_currency = ?", "SLE").Count(ctx); n != 1 {
		t.Errorf("count by a hook-filled column = %d", n)
	}
	bad := &worker{Root: ddd.NewRoot("w_2"), name: "Bob"}
	if err := repo.Save(ctx, bad); err == nil || !strings.Contains(err.Error(), "no currency") {
		t.Errorf("FromDomain error = %v", err)
	}
	if bad.Version() != 0 {
		t.Errorf("failed save changed the version to %d", bad.Version())
	}
}

// Mapping mistakes are reported when the repository is made.

type missingRecord struct {
	porm.Aggregate
	Period string
}

func (missingRecord) TableName() string { return "runs" }

type extraRecord struct {
	runRecord
	Extra string
}

type mistypedRecord struct {
	porm.Aggregate
	Period int64
	Status string
	Lines  []lineRecord
	Totals map[string]moneyRecord
	Note   *string
	Labels [2]string
}

type badHookRecord struct {
	runRecord
}

func (*badHookRecord) ToDomain(r run) {}

type noVersion struct {
	ID string `db:"id,pk"`
}

type versionedRecord struct {
	ID      string `db:"id,pk"`
	Version int64  `db:"version,version"`
}

func (*versionedRecord) FromDomain(*noVersion) {}

func TestViaReportsMappingMistakes(t *testing.T) {
	db := memdb.New()
	for name, tc := range map[string]struct {
		make func()
		want []string
	}{
		"missing": {func() { memdb.Repo[run](db, porm.Via[missingRecord]()) },
			[]string{"porm_test.run.status has no field in porm_test.missingRecord", "run.lines has no field", "restore it in ToDomain"}},
		"extra": {func() { memdb.Repo[run](db, porm.Via[extraRecord]()) },
			[]string{"porm_test.extraRecord.Extra has no field in porm_test.run", "fill it in FromDomain"}},
		"mistyped": {func() { memdb.Repo[run](db, porm.Via[mistypedRecord]()) },
			[]string{"run.period → porm_test.mistypedRecord.Period: no conversion from string to int64"}},
		"bad hook": {func() { memdb.Repo[run](db, porm.Via[badHookRecord]()) },
			[]string{"badHookRecord.ToDomain must be func(*porm_test.run)"}},
		"role without a domain field": {func() { memdb.Repo[noVersion](db, porm.Via[versionedRecord]()) },
			[]string{`version column "version" needs a field in porm_test.noVersion`}},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				err, _ := recover().(error)
				if err == nil {
					t.Fatal("no panic")
				}
				for _, w := range tc.want {
					if !strings.Contains(err.Error(), w) {
						t.Errorf("error %q\nlacks %q", err, w)
					}
				}
			}()
			tc.make()
		})
	}
}
