// Package memdb is an in-memory porm backend for unit tests. memdb.Repo
// returns the same *porm.Repo as porm.NewRepo, so services keep one
// repository type and tests need no database:
//
//	db := memdb.New()
//	payruns := memdb.Repo[PayRun](db)
//	svc := payroll.NewService(db, payruns) // db is a porm.Transactor
//	…
//	msgs := db.Messages() // events Save wrote to the outbox
//
// It follows porm's semantics for keys, versions, transactions (with
// rollback), ordering and keyset pagination. Where understands the simple
// conditions most repositories use, joined by AND:
//
//	col = ?   col <> ?   col != ?   col < ?   col <= ?   col > ?   col >= ?
//	col IS NULL   col IS NOT NULL   col = ANY(?)   col <> ALL(?)
//	col LIKE ?   col ILIKE ?   col NOT LIKE ?
//
// Anything else returns an error that says so. Columns tagged unique are
// checked; foreign keys, check constraints and defaults are not emulated.
// Transactions run one at a time; values are stored as shallow copies.
package memdb

import (
	"context"
	"reflect"
	"slices"
	"sync"

	"github.com/gokoda/core/event"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/model"
)

// DB holds every table and the outbox. It is a porm.Transactor.
type DB struct {
	txMu   sync.Mutex // one write transaction at a time
	mu     sync.Mutex // guards tables and outbox
	tables map[string]map[any]any
	outbox []event.Message
}

// New returns an empty in-memory database.
func New() *DB { return &DB{tables: map[string]map[any]any{}} }

// Repo returns a repository for T stored in db, with the same options as
// porm.NewRepo (such as porm.Via). It panics if T can't be mapped, like
// porm.NewRepo.
func Repo[T any](db *DB, opts ...porm.RepoOption) *porm.Repo[T] {
	return porm.NewRepoOn[T](db, opts...)
}

// OpenStore implements porm.StoreOpener: the table of struct type t.
func (db *DB) OpenStore(t reflect.Type) (porm.Store, error) {
	s, err := model.OfType(t, true)
	if err != nil {
		return nil, err
	}
	return &table{db: db, s: s}, nil
}

// Messages returns a copy of the messages written to the outbox, in order.
func (db *DB) Messages() []event.Message {
	db.mu.Lock()
	defer db.mu.Unlock()
	return slices.Clone(db.outbox)
}

// ClearMessages empties the outbox.
func (db *DB) ClearMessages() {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.outbox = nil
}

type txKey struct{ db *DB }

func (db *DB) inTx(ctx context.Context) bool { return ctx.Value(txKey{db}) != nil }

// Tx runs fn in a transaction: if fn returns an error or panics, every
// change made through ctx is undone. A Tx inside another works like a
// Postgres savepoint: if it fails, only its own changes are undone and the
// error goes back to the outer function. Options are accepted for
// compatibility and ignored.
func (db *DB) Tx(ctx context.Context, fn func(ctx context.Context) error, _ ...pg.TxOption) (err error) {
	if !db.inTx(ctx) {
		db.txMu.Lock()
		defer db.txMu.Unlock()
		ctx = context.WithValue(ctx, txKey{db}, true)
	}
	tables, outbox := db.snapshot()
	restore := func() {
		db.mu.Lock()
		db.tables, db.outbox = tables, outbox
		db.mu.Unlock()
	}
	defer func() {
		if p := recover(); p != nil {
			restore()
			panic(p)
		}
	}()
	if err = fn(ctx); err != nil {
		restore()
	}
	return err
}

func (db *DB) snapshot() (map[string]map[any]any, []event.Message) {
	db.mu.Lock()
	defer db.mu.Unlock()
	tables := make(map[string]map[any]any, len(db.tables))
	for name, rows := range db.tables {
		copied := make(map[any]any, len(rows))
		for k, v := range rows {
			copied[k] = v
		}
		tables[name] = copied
	}
	return tables, slices.Clone(db.outbox)
}

// write runs f with the tables locked. Outside a transaction it also takes
// the transaction lock, so a concurrent transaction's rollback can't erase it.
func (db *DB) write(ctx context.Context, f func() error) error {
	if !db.inTx(ctx) {
		db.txMu.Lock()
		defer db.txMu.Unlock()
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	return f()
}

// read runs f with the tables locked.
func (db *DB) read(f func() error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return f()
}

func (db *DB) table(name string) map[any]any {
	t := db.tables[name]
	if t == nil {
		t = map[any]any{}
		db.tables[name] = t
	}
	return t
}
