package porm

import (
	"context"
	"log/slog"
	"reflect"

	"github.com/gokoda/core/di"
	"github.com/gokoda/core/event"
	"github.com/gokoda/core/gokoda"
	"github.com/gokoda/plug/pg"
)

// ModuleOption adds something to Module.
type ModuleOption func(*moduleConfig)

type moduleConfig struct {
	repos  []func(b *gokoda.Binder, auto bool)
	tables []Table
	relay  []RelayOption
	hasRel bool
	auto   bool
}

// WithRepo provides a *Repo[T] over the service's *pg.DB. Embed it in a
// repository adapter to add the domain's own queries:
//
//	type PayRuns struct{ *porm.Repo[payrun.PayRun] } // injected
//
//	func (r *PayRuns) ForPeriod(ctx context.Context, period string) (*payrun.PayRun, error) {
//		return r.Where("period = ?", period).First(ctx)
//	}
//
// Via stores T through a persistence record, keeping the domain free of
// persistence:
//
//	porm.WithRepo[payrun.PayRun](porm.Via[records.PayRun](), porm.Index("status", "create_time"))
//
// With AutoMigrate, the table (T's, or the record's) is created or extended
// at start-up, and Index and UniqueIndex add indexes to it (see TableOf).
// A model or record that can't be mapped stops the start-up with the
// reason.
func WithRepo[T any](opts ...RepoOption) ModuleOption {
	return func(c *moduleConfig) {
		rc := collect(opts)
		stored := reflect.TypeFor[T]()
		if rc.record != nil {
			stored = rc.record
		}
		c.tables = append(c.tables, tableOf(stored, rc.table))
		c.repos = append(c.repos, func(b *gokoda.Binder, auto bool) {
			if auto {
				// Depending on the migrator orders every user of the repository
				// after it, so they start on the current schema.
				b.Provide(func(db *pg.DB, enc di.Optional[event.Encoder], _ *migrator) (*Repo[T], error) {
					return newRepo[T](pgOpener{db}, withEncoder(opts, enc))
				})
				return
			}
			b.Provide(func(db *pg.DB, enc di.Optional[event.Encoder]) (*Repo[T], error) {
				return newRepo[T](pgOpener{db}, withEncoder(opts, enc))
			})
		})
	}
}

// withEncoder adds the service's event.Encoder, when it has one, before
// the repository's own options, so an explicit WithEncoder still wins.
func withEncoder(opts []RepoOption, enc di.Optional[event.Encoder]) []RepoOption {
	if e, ok := enc.Get(); ok {
		return append([]RepoOption{WithEncoder(e)}, opts...)
	}
	return opts
}

// WithRelay runs the outbox relay, publishing saved events through the
// service's event.Publisher (pulsar.Module's WithPublisher provides one).
// With AutoMigrate, the outbox table is created at start-up too.
func WithRelay(opts ...RelayOption) ModuleOption {
	return func(c *moduleConfig) { c.hasRel, c.relay = true, append(c.relay, opts...) }
}

// AutoMigrate creates the tables of the WithRepo models (and the outbox,
// with WithRelay) when the service starts, and adds the columns and indexes
// they gain later; see Migrate for what it changes and what it refuses to.
// It runs after pg.Module's goose migrations, so the two can be mixed.
func AutoMigrate() ModuleOption { return func(c *moduleConfig) { c.auto = true } }

// Module adds repositories and the outbox relay to a gokoda service; it
// needs pg.Module for the database.
//
//	pg.Module(),
//	porm.Module(
//		porm.WithRepo[employee.Employee](),
//		porm.WithRepo[payrun.PayRun](porm.Index("status", "create_time")),
//		porm.WithRelay(),
//		porm.AutoMigrate(),
//	),
func Module(opts ...ModuleOption) gokoda.Module {
	var c moduleConfig
	for _, o := range opts {
		o(&c)
	}
	return gokoda.NewModule("porm", func(b *gokoda.Binder) error {
		if c.auto {
			tables := c.tables
			if c.hasRel {
				tables = append(tables, Outbox())
			}
			for _, t := range tables {
				if t.err != nil {
					return t.err
				}
			}
			b.Provide(func(db *pg.DB, logger *slog.Logger) *migrator {
				return &migrator{db: db, tables: tables, log: logger}
			})
		}
		for _, r := range c.repos {
			r(b, c.auto)
		}
		if c.hasRel {
			relayOpts := c.relay
			if c.auto {
				b.Provide(func(db *pg.DB, pub event.Publisher, logger *slog.Logger, _ *migrator) *Relay {
					return NewRelay(db, pub, append([]RelayOption{WithRelayLogger(logger)}, relayOpts...)...)
				})
			} else {
				b.Provide(func(db *pg.DB, pub event.Publisher, logger *slog.Logger) *Relay {
					return NewRelay(db, pub, append([]RelayOption{WithRelayLogger(logger)}, relayOpts...)...)
				})
			}
		}
		return nil
	})
}

// migrator is the component AutoMigrate adds: it runs Migrate on start.
type migrator struct {
	db     *pg.DB
	tables []Table
	log    *slog.Logger
}

func (m *migrator) Name() string { return "porm-migrate" }

func (m *migrator) Start(ctx context.Context) error {
	plan, err := migrate(ctx, m.db, m.tables)
	if plan != nil {
		for _, w := range plan.Warnings {
			m.log.WarnContext(ctx, "schema drift", "detail", w)
		}
	}
	if err != nil {
		return err
	}
	if n := len(plan.Statements); n > 0 {
		m.log.InfoContext(ctx, "migrated the schema", "statements", n)
	}
	return nil
}

func (m *migrator) Stop(context.Context) error { return nil }
