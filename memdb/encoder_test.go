package memdb

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/event"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/conformance"
)

// upper encodes event names in capitals and skips nothing but "skip".
type upper struct{ skip, fail string }

func (u upper) Encode(env ddd.Envelope) (event.Message, error) {
	switch env.Name {
	case u.skip:
		return event.Message{}, event.ErrSkip
	case u.fail:
		return event.Message{}, errors.New("no encoding")
	}
	return event.NewMessage(env, []byte(strings.ToUpper(env.Name))), nil
}

func TestSaveUsesTheEncoder(t *testing.T) {
	ctx := context.Background()
	db := New()
	r := Repo[conformance.PayRun](db, porm.WithEncoder(upper{}))
	p := conformance.NewPayRun("run_1", "draft", 0)
	_ = p.Approve("ada")
	if err := r.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	msgs := db.Messages()
	if len(msgs) != 1 || string(msgs[0].Data) != "PAYRUN.APPROVED" || msgs[0].Key != "run_1" {
		t.Fatalf("messages = %+v", msgs)
	}
}

func TestSaveSkipsAndFailsWithTheEncoder(t *testing.T) {
	ctx := context.Background()
	db := New()
	skip := Repo[conformance.PayRun](db, porm.WithEncoder(upper{skip: "payrun.approved"}))
	p := conformance.NewPayRun("run_1", "draft", 0)
	_ = p.Approve("ada")
	if err := skip.Save(ctx, p); err != nil || len(db.Messages()) != 0 {
		t.Fatalf("skipped event: %v, %d messages", err, len(db.Messages()))
	}

	fail := Repo[conformance.PayRun](db, porm.WithEncoder(upper{fail: "payrun.approved"}))
	q := conformance.NewPayRun("run_2", "draft", 0)
	_ = q.Approve("ada")
	if err := fail.Save(ctx, q); err == nil || !strings.Contains(err.Error(), "encode payrun.approved: no encoding") {
		t.Fatalf("err = %v", err)
	}
	if _, err := fail.Find(ctx, "run_2"); err == nil {
		t.Error("the aggregate was saved although its event couldn't be encoded")
	}
}
