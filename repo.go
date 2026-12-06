// Package porm is a light, explicit ORM for Postgres on top of
// github.com/gokoda/plug/pg. It maps structs with `db` tags, saves DDD
// aggregates with optimistic concurrency and a transactional outbox, and
// queries with bound parameters only.
//
//	type PayRun struct {
//		ddd.Root      // id, version, create/update/delete times
//		status string // private fields map too: column "status"
//	}
//
//	payruns := porm.NewRepo[PayRun](db)
//	p, err := payruns.Find(ctx, id)
//	err = payruns.Save(ctx, p) // UPDATE … WHERE version = $n, events into the outbox
//	list, err := payruns.Where("status = ?", "draft").Order("id DESC").Limit(50).All(ctx)
//
// Transactions travel in the context (see Tx): every repository call made
// with the context inside Tx joins the transaction. For unit tests,
// porm/memdb returns the same *Repo backed by memory.
//
// Mapping is automatic: every field, exported or not, maps to the
// snake_case of its name (financialAccountID → financial_account_id), so
// aggregates keep their state private and need no conversion code.
// Functions, channels and sync primitives are skipped, and embedded structs
// (such as ddd.Root) are flattened. Tags refine it: `db:"column"` renames a
// column, `db:"column,pk"` marks the primary key, `db:"column,version"` the
// optimistic-lock version, `db:"column,created"` and `db:"column,updated"`
// times porm stamps on insert and on every write, `db:"column,soft_delete"`
// a *time.Time that Delete sets instead of removing the row,
// `db:"column,unique"` a unique column (enforced by memdb; declare the
// constraint in your migration for Postgres), and `db:"-"` skips a field. The table is the
// result of a TableName() string method, or the snake_case plural of the
// type name (PayRun → pay_runs).
//
// Trade-offs: Order accepts column names only (no expressions) so ORDER BY
// can't carry injected SQL; use Raw for anything the builder can't express.
// Repositories return *T so aggregates with pointer-receiver methods work
// directly.
package porm

import (
	"context"
	"reflect"
	"time"

	"github.com/gokoda/core/ddd"
	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm/internal/model"
)

// Backend stores one model type. porm's Postgres backend and porm/memdb
// implement it; services don't need it unless they write another backend.
//
// Version semantics (when the model has a version column): Insert stores
// the model as given; Update writes only if the stored version equals the
// model's version and stores version+1, returning an errs.KindConflict
// error with code "version_conflict" otherwise; Upsert stores version 1 for
// new rows and stored+1 for existing ones and returns the new version.
// Backends never modify the model passed in, except Find and Select, which
// fill new values.
type Backend[T any] interface {
	Find(ctx context.Context, id any) (*T, error)
	Insert(ctx context.Context, m *T) error
	Update(ctx context.Context, m *T) error
	Upsert(ctx context.Context, m *T) (version int64, err error)
	// InsertAll inserts several rows at once, as given.
	InsertAll(ctx context.Context, ms []*T) error
	// Delete sets the soft_delete column if the model has one, and removes
	// the row otherwise; Purge always removes it; Restore clears the
	// soft_delete column. All return errs.KindNotFound for a missing row.
	Delete(ctx context.Context, id any) error
	Purge(ctx context.Context, id any) error
	Restore(ctx context.Context, id any) error
	Select(ctx context.Context, q Spec) ([]*T, error)
	Count(ctx context.Context, q Spec) (int64, error)
	// AddMessages writes messages to the outbox, in the transaction in ctx.
	AddMessages(ctx context.Context, msgs []event.Message) error
	Transactor
}

// Spec is a query as backends receive it.
type Spec struct {
	Where []Cond          // AND-ed; each SQL uses ? placeholders
	Order []model.OrderBy // empty means unordered
	Limit int             // zero means no limit
	After []any           // keyset values, one per Order term; nil means from the start
	// WithDeleted includes soft-deleted rows; otherwise backends skip them.
	WithDeleted bool
}

// Cond is one WHERE condition with its arguments.
type Cond struct {
	SQL  string
	Args []any
}

// Transactor runs a function in a transaction carried by its context.
// *pg.DB and *memdb.DB implement it.
type Transactor interface {
	Tx(ctx context.Context, fn func(ctx context.Context) error, opts ...pg.TxOption) error
}

// Tx runs fn in a transaction of t. Every repository call made with the
// context passed to fn joins it; fn's error rolls everything back. Nested
// calls join the outer transaction.
func Tx(ctx context.Context, t Transactor, fn func(ctx context.Context) error, opts ...pg.TxOption) error {
	return t.Tx(ctx, fn, opts...)
}

// Repo reads and writes values of the struct type T.
type Repo[T any] struct {
	b Backend[T]
	s *model.Schema
}

// NewRepo returns a Postgres repository for T. It panics if T can't be
// mapped (no primary key, duplicate columns, bad tags): models are fixed at
// compile time, so that is a programming error caught by the first test.
func NewRepo[T any](db *pg.DB) *Repo[T] {
	s := mustSchema[T]()
	return &Repo[T]{b: newPGBackend[T](db, s), s: s}
}

// NewRepoWith returns a repository for T on another backend, such as
// porm/memdb. It panics if T can't be mapped.
func NewRepoWith[T any](b Backend[T]) *Repo[T] {
	return &Repo[T]{b: b, s: mustSchema[T]()}
}

func mustSchema[T any]() *model.Schema {
	s, err := model.Of[T](true)
	if err != nil {
		panic(err)
	}
	return s
}

// Find returns the row with the given primary key, or an errs.KindNotFound
// error.
func (r *Repo[T]) Find(ctx context.Context, id any) (*T, error) { return r.b.Find(ctx, id) }

// Insert adds m. A versioned model is stored at version 1 and m's version
// is set to 1. A duplicate key is an errs.KindConflict error.
func (r *Repo[T]) Insert(ctx context.Context, m *T) error {
	old, ok := r.version(m)
	if ok {
		r.setVersion(m, 1)
	}
	undo := r.stamp(m, true)
	if err := r.b.Insert(ctx, m); err != nil {
		if ok {
			r.setVersion(m, old)
		}
		undo()
		return err
	}
	return nil
}

// Update writes every column of m. For a versioned model it succeeds only
// if the stored version still equals m's (optimistic concurrency), then
// increments m's version; otherwise it returns an errs.KindConflict error
// with code "version_conflict". A missing row is errs.KindNotFound.
func (r *Repo[T]) Update(ctx context.Context, m *T) error {
	undo := r.stamp(m, false)
	if err := r.b.Update(ctx, m); err != nil {
		undo()
		return err
	}
	if v, ok := r.version(m); ok {
		r.setVersion(m, v+1)
	}
	return nil
}

// Upsert inserts m, or overwrites the row with the same primary key without
// a version check. m's version is set to the stored version.
func (r *Repo[T]) Upsert(ctx context.Context, m *T) error {
	undo := r.stamp(m, true)
	v, err := r.b.Upsert(ctx, m)
	if err != nil {
		undo()
		return err
	}
	if _, ok := r.version(m); ok {
		r.setVersion(m, v)
	}
	return nil
}

// Delete removes the row with the given primary key, or returns an
// errs.KindNotFound error. If T has a soft_delete column (a *time.Time
// tagged `db:"deleted_at,soft_delete"`), Delete sets it instead, and Find
// and queries skip the row unless the query asks for WithDeleted.
func (r *Repo[T]) Delete(ctx context.Context, id any) error { return r.b.Delete(ctx, id) }

// Save stores an aggregate and its recorded events in one transaction
// (joining the one in ctx, if any). A versioned model at version 0 is
// inserted, otherwise updated with the version check; a model without a
// version column is upserted. If T embeds ddd.Root, the events recorded
// since the last save are written to the outbox, with their aggregate type
// and the correlation and causation IDs from ctx (see ddd.Events), and
// cleared once saved.
//
// If the transaction fails, m's version and events are left as they were.
// If Save joined an outer transaction that later rolls back, m is not
// restored: reload it before retrying.
func (r *Repo[T]) Save(ctx context.Context, m *T) error {
	before, versioned := r.version(m)
	err := r.b.Tx(ctx, func(ctx context.Context) error { return r.save(ctx, m) })
	if err != nil {
		if versioned {
			r.setVersion(m, before)
		}
		return err
	}
	if agg, ok := any(m).(ddd.Aggregate); ok {
		agg.AggregateRoot().PullEvents()
	}
	return nil
}

// save writes m and its events; the caller provides the transaction.
func (r *Repo[T]) save(ctx context.Context, m *T) error {
	before, versioned := r.version(m)
	var err error
	switch {
	case versioned && before == 0:
		err = r.Insert(ctx, m)
	case versioned:
		err = r.Update(ctx, m)
	default:
		err = r.Upsert(ctx, m)
	}
	agg, isAgg := any(m).(ddd.Aggregate)
	if err != nil || !isAgg {
		return err
	}
	evs := ddd.Events(ctx, agg)
	if len(evs) == 0 {
		return nil
	}
	msgs, err := event.Marshal(evs...)
	if err != nil {
		return err
	}
	for i := range msgs {
		msgs[i].Headers = withTrace(ctx, msgs[i].Headers)
	}
	return r.b.AddMessages(ctx, msgs)
}

// SaveAll saves several aggregates and their events in one transaction:
// all are stored or none. On failure every model's version and events are
// left as they were.
func (r *Repo[T]) SaveAll(ctx context.Context, ms ...*T) error {
	before := make([]int64, len(ms))
	for i, m := range ms {
		before[i], _ = r.version(m)
	}
	err := r.b.Tx(ctx, func(ctx context.Context) error {
		for _, m := range ms {
			if err := r.save(ctx, m); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if r.s.Version != nil {
			for i, m := range ms {
				r.setVersion(m, before[i])
			}
		}
		return err
	}
	for _, m := range ms {
		if agg, ok := any(m).(ddd.Aggregate); ok {
			agg.AggregateRoot().PullEvents()
		}
	}
	return nil
}

// InsertAll inserts several rows in one statement (versioned models at
// version 1). Unlike SaveAll it writes no events; use it for bulk loads.
func (r *Repo[T]) InsertAll(ctx context.Context, ms ...*T) error {
	if len(ms) == 0 {
		return nil
	}
	before := make([]int64, len(ms))
	undos := make([]func(), len(ms))
	for i, m := range ms {
		if old, ok := r.version(m); ok {
			before[i] = old
			r.setVersion(m, 1)
		}
		undos[i] = r.stamp(m, true)
	}
	if err := r.b.InsertAll(ctx, ms); err != nil {
		for i, m := range ms {
			if r.s.Version != nil {
				r.setVersion(m, before[i])
			}
			undos[i]()
		}
		return err
	}
	return nil
}

// Purge removes the row with the given primary key, even if the model has
// a soft_delete column, or returns an errs.KindNotFound error.
func (r *Repo[T]) Purge(ctx context.Context, id any) error { return r.b.Purge(ctx, id) }

// Restore undoes a soft delete. It returns an errs.KindNotFound error if no
// soft-deleted row has that key, and an error if T has no soft_delete column.
func (r *Repo[T]) Restore(ctx context.Context, id any) error { return r.b.Restore(ctx, id) }

// Query starts an empty query: every row, unordered.
func (r *Repo[T]) Query() *Query[T] { return &Query[T]{r: r} }

// Where starts a query with a condition; see Query.Where.
func (r *Repo[T]) Where(cond string, args ...any) *Query[T] { return r.Query().Where(cond, args...) }

// Order starts a query with an order; see Query.Order.
func (r *Repo[T]) Order(order string) *Query[T] { return r.Query().Order(order) }

// Limit starts a query with a limit; see Query.Limit.
func (r *Repo[T]) Limit(n int) *Query[T] { return r.Query().Limit(n) }

// stamp sets the updated column to now and, when inserting, the created
// column to now if it is zero (otherwise to its own value at the
// microsecond precision Postgres keeps). The returned function restores both, for a write
// that fails.
func (r *Repo[T]) stamp(m *T, insert bool) (undo func()) {
	ptr := reflect.ValueOf(m)
	var fields []*model.Field
	if r.s.Updated != nil {
		fields = append(fields, r.s.Updated)
	}
	if insert && r.s.Created != nil {
		fields = append(fields, r.s.Created)
	}
	if len(fields) == 0 {
		return func() {}
	}
	now := time.Now().UTC().Truncate(time.Microsecond) // Postgres keeps microseconds
	old := make([]reflect.Value, len(fields))
	for i, f := range fields {
		v := r.s.Value(ptr, f)
		old[i] = reflect.ValueOf(v.Interface())
		at := now
		if f == r.s.Created {
			// keep a creation time the model already has, at storage precision
			if t := v.Interface().(time.Time); !t.IsZero() {
				at = t.UTC().Truncate(time.Microsecond)
			}
		}
		v.Set(reflect.ValueOf(at))
	}
	return func() {
		for i, f := range fields {
			r.s.Value(ptr, f).Set(old[i])
		}
	}
}

func (r *Repo[T]) version(m *T) (int64, bool) {
	if r.s.Version == nil {
		return 0, false
	}
	return r.s.Value(reflect.ValueOf(m), r.s.Version).Int(), true
}

func (r *Repo[T]) setVersion(m *T, v int64) {
	r.s.Value(reflect.ValueOf(m), r.s.Version).SetInt(v)
}

// ErrNotFound reports whether err is an errs.KindNotFound error, for
// readability at call sites: if porm.ErrNotFound(err) { … }.
func ErrNotFound(err error) bool { return errs.Is(err, errs.KindNotFound) }

var _ ddd.Repository[struct{ ddd.Root }] = (*Repo[struct{ ddd.Root }])(nil)
