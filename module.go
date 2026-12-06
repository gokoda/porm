package porm

import (
	"log/slog"

	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/pg"
)

// ModuleOption adds something to Module.
type ModuleOption func(b *gokoda.Binder)

// WithRepo provides a *Repo[T] over the service's *pg.DB. Embed it in a
// repository adapter to add the domain's own queries:
//
//	type PayRuns struct{ *porm.Repo[payrun.PayRun] } // injected
//
//	func (r *PayRuns) ForPeriod(ctx context.Context, period string) (*payrun.PayRun, error) {
//		return r.Where("period = ?", period).First(ctx)
//	}
func WithRepo[T any]() ModuleOption {
	return func(b *gokoda.Binder) { b.Provide(NewRepo[T]) }
}

// WithRelay runs the outbox relay, publishing saved events through the
// service's event.Publisher (pulsar.Module's WithPublisher provides one).
func WithRelay(opts ...RelayOption) ModuleOption {
	return func(b *gokoda.Binder) {
		b.Provide(func(db *pg.DB, pub event.Publisher, logger *slog.Logger) *Relay {
			return NewRelay(db, pub, append([]RelayOption{WithRelayLogger(logger)}, opts...)...)
		})
	}
}

// Module adds repositories and the outbox relay to a gokoda service; it
// needs pg.Module for the database.
//
//	pg.Module(pg.WithMigrations(migrations.FS)),
//	porm.Module(porm.WithRepo[payrun.PayRun](), porm.WithRepo[employee.Employee](), porm.WithRelay()),
func Module(opts ...ModuleOption) gokoda.Module {
	return gokoda.NewModule("porm", func(b *gokoda.Binder) error {
		for _, o := range opts {
			o(b)
		}
		return nil
	})
}
