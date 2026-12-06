package porm_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/porm/memdb"
)

func TestSaveCarriesTraceContext(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	tp := sdktrace.NewTracerProvider()
	db := memdb.New()
	payruns := memdb.Repo[PayRun](db)

	ctx, span := tp.Tracer("t").Start(context.Background(), "request")
	p := &PayRun{Root: ddd.Root{ID: "run_1"}, Status: "draft"}
	_ = p.Approve("ada")
	if err := payruns.Save(ctx, p); err != nil {
		t.Fatal(err)
	}
	span.End()
	tp2 := db.Messages()[0].Headers["traceparent"]
	if tp2 == "" || tp2[3:35] != span.SpanContext().TraceID().String() {
		t.Errorf("traceparent = %q, want trace %s", tp2, span.SpanContext().TraceID())
	}

	q := &PayRun{Root: ddd.Root{ID: "run_2"}, Status: "draft"}
	_ = q.Approve("bob")
	_ = payruns.Save(context.Background(), q)
	if _, ok := db.Messages()[1].Headers["traceparent"]; ok {
		t.Error("no span, no traceparent")
	}
}
