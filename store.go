package porm

import (
	"context"
	"reflect"

	"github.com/gokoda/core/event"
	"github.com/gokoda/plug/pg"
)

// Store stores the rows of one struct type. Values are pointers to that
// type: Find and Select return new ones, and writes take them as given.
// porm's Postgres store and porm/memdb implement it; the version semantics
// are Backend's. Services don't need it unless they write another backend.
type Store interface {
	Find(ctx context.Context, id any) (any, error)
	Insert(ctx context.Context, row any) error
	Update(ctx context.Context, row any) error
	Upsert(ctx context.Context, row any) (version int64, err error)
	InsertAll(ctx context.Context, rows []any) error
	Delete(ctx context.Context, id any) error
	Purge(ctx context.Context, id any) error
	Restore(ctx context.Context, id any) error
	Select(ctx context.Context, q Spec) ([]any, error)
	Count(ctx context.Context, q Spec) (int64, error)
	AddMessages(ctx context.Context, msgs []event.Message) error
	Transactor
}

// StoreOpener opens the Store of a struct type. *memdb.DB implements it;
// NewRepoOn makes repositories on it.
type StoreOpener interface {
	OpenStore(t reflect.Type) (Store, error)
}

// backendStore adapts a typed Backend to Store.
type backendStore[T any] struct{ b Backend[T] }

func (s backendStore[T]) Find(ctx context.Context, id any) (any, error) {
	m, err := s.b.Find(ctx, id)
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (s backendStore[T]) Insert(ctx context.Context, row any) error { return s.b.Insert(ctx, row.(*T)) }
func (s backendStore[T]) Update(ctx context.Context, row any) error { return s.b.Update(ctx, row.(*T)) }
func (s backendStore[T]) Upsert(ctx context.Context, row any) (int64, error) {
	return s.b.Upsert(ctx, row.(*T))
}

func (s backendStore[T]) InsertAll(ctx context.Context, rows []any) error {
	ms := make([]*T, len(rows))
	for i, r := range rows {
		ms[i] = r.(*T)
	}
	return s.b.InsertAll(ctx, ms)
}

func (s backendStore[T]) Delete(ctx context.Context, id any) error  { return s.b.Delete(ctx, id) }
func (s backendStore[T]) Purge(ctx context.Context, id any) error   { return s.b.Purge(ctx, id) }
func (s backendStore[T]) Restore(ctx context.Context, id any) error { return s.b.Restore(ctx, id) }

func (s backendStore[T]) Select(ctx context.Context, q Spec) ([]any, error) {
	ms, err := s.b.Select(ctx, q)
	if err != nil {
		return nil, err
	}
	out := make([]any, len(ms))
	for i, m := range ms {
		out[i] = m
	}
	return out, nil
}

func (s backendStore[T]) Count(ctx context.Context, q Spec) (int64, error) { return s.b.Count(ctx, q) }
func (s backendStore[T]) AddMessages(ctx context.Context, msgs []event.Message) error {
	return s.b.AddMessages(ctx, msgs)
}

func (s backendStore[T]) Tx(ctx context.Context, fn func(context.Context) error, opts ...pg.TxOption) error {
	return s.b.Tx(ctx, fn, opts...)
}
