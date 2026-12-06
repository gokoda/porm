package porm_test

import (
	"context"
	"fmt"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/memdb"
)

// PayRun keeps its state private; porm maps id, version, the timestamps,
// status and due without any persistence code.
type PayRun struct {
	ddd.Root
	status string
	due    time.Time
}

func NewPayRun(id string, due time.Time) *PayRun {
	return &PayRun{Root: ddd.NewRoot(id), status: "draft", due: due}
}

func (p *PayRun) Status() string { return p.status }

type PayRunApproved struct {
	By string `json:"by"`
}

func (PayRunApproved) EventName() string { return "payrun.approved" }

func (p *PayRun) Approve(by string) error {
	if p.status != "draft" {
		return errs.Precondition("only draft pay runs can be approved")
	}
	p.status = "approved"
	p.Record(PayRunApproved{By: by})
	return nil
}

// In production: db, _ := pg.Open(ctx, cfg); payruns := porm.NewRepo[PayRun](db).
// memdb gives the same *porm.Repo without a database.
func Example() {
	ctx := context.Background()
	db := memdb.New()
	payruns := memdb.Repo[PayRun](db)

	_ = payruns.Save(ctx, NewPayRun("run_1", time.Now()))

	err := porm.Tx(ctx, db, func(ctx context.Context) error {
		p, err := payruns.Find(ctx, "run_1")
		if err != nil {
			return err
		}
		if err := p.Approve("ada"); err != nil {
			return err
		}
		return payruns.Save(ctx, p) // version check + event into the outbox
	})

	p, _ := payruns.Find(ctx, "run_1")
	fmt.Println(err, p.Status(), p.Version(), p.UpdateTime().After(p.CreateTime()))
	for _, m := range db.Messages() {
		fmt.Println(m.Name, m.Key, string(m.Data))
	}
	// Output:
	// <nil> approved 2 true
	// payrun.approved run_1 {"by":"ada"}
}

func ExampleQuery_Page() {
	ctx := context.Background()
	payruns := memdb.Repo[PayRun](memdb.New())
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := range 5 {
		_ = payruns.Insert(ctx, NewPayRun(fmt.Sprintf("run_%d", i), start.Add(time.Duration(i)*time.Hour)))
	}

	q := payruns.Where("status = ?", "draft").Order("due DESC").Limit(2)
	page, _ := q.Page(ctx)
	for page.Next != "" {
		fmt.Print(len(page.Items), " ")
		page, _ = q.After(page.Next).Page(ctx)
	}
	fmt.Println(len(page.Items))
	// Output: 2 2 1
}

func ExampleRepo_Save_conflict() {
	ctx := context.Background()
	payruns := memdb.Repo[PayRun](memdb.New())
	_ = payruns.Save(ctx, NewPayRun("run_1", time.Now()))

	a, _ := payruns.Find(ctx, "run_1")
	b, _ := payruns.Find(ctx, "run_1")
	_ = a.Approve("ada")
	_ = payruns.Save(ctx, a)

	_ = b.Approve("grace")
	err := payruns.Save(ctx, b) // b was loaded before a's save
	fmt.Println(errs.KindOf(err), errs.Code(err))
	// Output: conflict version_conflict
}

func ExampleNewRelay() {
	var pub event.Publisher = event.NewMux() // in production, a Pulsar publisher
	_ = pub
	// a.Add(porm.NewRelay(db, pub)) // publishes the outbox until shutdown
}
