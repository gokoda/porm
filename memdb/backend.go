package memdb

import (
	"context"
	"reflect"
	"slices"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/ids"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/model"
)

// backend is the in-memory porm.Backend. Rows are stored as T values keyed
// by their primary key, converted to the pk field's type.
type backend[T any] struct {
	db *DB
	s  *model.Schema
}

func (b *backend[T]) Tx(ctx context.Context, fn func(context.Context) error, opts ...pg.TxOption) error {
	return b.db.Tx(ctx, fn, opts...)
}

// key converts id to the pk field's type, so Find(ctx, 1) works for an
// int64 key.
func (b *backend[T]) key(id any) (any, error) {
	v := reflect.ValueOf(id)
	if !v.IsValid() {
		return nil, errs.Invalid("%s: nil primary key", b.s.Table)
	}
	if t := b.s.PK.Type; v.Type() != t {
		if !v.CanConvert(t) {
			return nil, errs.Invalid("%s: primary key %v is a %s, want %s", b.s.Table, id, v.Type(), t)
		}
		v = v.Convert(t)
	}
	return v.Interface(), nil
}

func (b *backend[T]) pk(m *T) any { return b.s.Value(reflect.ValueOf(m), b.s.PK).Interface() }

func (b *backend[T]) rows() map[any]any { return b.db.table(b.s.Table) }

func (b *backend[T]) Find(ctx context.Context, id any) (*T, error) {
	k, err := b.key(id)
	if err != nil {
		return nil, err
	}
	var out *T
	err = b.db.read(func() error {
		v, ok := b.rows()[k]
		if !ok {
			return model.NotFound(b.s, id)
		}
		c := v.(T)
		out = &c
		return nil
	})
	return out, err
}

func (b *backend[T]) Insert(ctx context.Context, m *T) error {
	return b.db.write(ctx, func() error {
		k := b.pk(m)
		if _, ok := b.rows()[k]; ok {
			return model.Duplicate(b.s, k)
		}
		b.rows()[k] = *m
		return nil
	})
}

func (b *backend[T]) Update(ctx context.Context, m *T) error {
	return b.db.write(ctx, func() error {
		k := b.pk(m)
		stored, ok := b.rows()[k]
		if !ok {
			return model.NotFound(b.s, k)
		}
		c := *m
		if v := b.s.Version; v != nil {
			cur := b.s.Value(reflect.ValueOf(m), v).Int()
			s := stored.(T)
			if b.s.Value(reflect.ValueOf(&s), v).Int() != cur {
				return model.VersionConflict(b.s, k)
			}
			b.s.Value(reflect.ValueOf(&c), v).SetInt(cur + 1)
		}
		b.rows()[k] = c
		return nil
	})
}

func (b *backend[T]) Upsert(ctx context.Context, m *T) (int64, error) {
	var version int64
	err := b.db.write(ctx, func() error {
		k := b.pk(m)
		c := *m
		if v := b.s.Version; v != nil {
			version = 1
			if stored, ok := b.rows()[k]; ok {
				s := stored.(T)
				version = b.s.Value(reflect.ValueOf(&s), v).Int() + 1
			}
			b.s.Value(reflect.ValueOf(&c), v).SetInt(version)
		}
		b.rows()[k] = c
		return nil
	})
	return version, err
}

func (b *backend[T]) Delete(ctx context.Context, id any) error {
	k, err := b.key(id)
	if err != nil {
		return err
	}
	return b.db.write(ctx, func() error {
		if _, ok := b.rows()[k]; !ok {
			return model.NotFound(b.s, id)
		}
		delete(b.rows(), k)
		return nil
	})
}

// matching returns copies of the rows that satisfy sp's conditions and
// cursor, sorted by sp's order.
func (b *backend[T]) matching(sp porm.Spec) ([]*T, error) {
	pred, err := compileWhere(b.s, sp.Where)
	if err != nil {
		return nil, err
	}
	var out []*T
	err = b.db.read(func() error {
		for _, v := range b.rows() {
			c := v.(T)
			row := reflect.ValueOf(&c)
			ok, err := pred(row)
			if err != nil {
				return err
			}
			if ok && (sp.After == nil || b.afterCursor(row, sp)) {
				out = append(out, &c)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	order := sp.Order
	if len(order) == 0 {
		order = model.WithPK(b.s, nil) // a stable order makes tests deterministic
	}
	slices.SortStableFunc(out, func(x, y *T) int {
		return b.compareRows(reflect.ValueOf(x), reflect.ValueOf(y), order)
	})
	return out, nil
}

func (b *backend[T]) compareRows(x, y reflect.Value, order []model.OrderBy) int {
	for _, o := range order {
		c := compare(b.s.Value(x, o.Field).Interface(), b.s.Value(y, o.Field).Interface())
		if o.Desc {
			c = -c
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

// afterCursor reports whether row sorts strictly after the cursor values.
func (b *backend[T]) afterCursor(row reflect.Value, sp porm.Spec) bool {
	for i, o := range sp.Order {
		c := compare(b.s.Value(row, o.Field).Interface(), sp.After[i])
		if o.Desc {
			c = -c
		}
		if c != 0 {
			return c > 0
		}
	}
	return false
}

func (b *backend[T]) Select(ctx context.Context, sp porm.Spec) ([]*T, error) {
	rows, err := b.matching(sp)
	if err != nil {
		return nil, err
	}
	if sp.Limit > 0 && len(rows) > sp.Limit {
		rows = rows[:sp.Limit]
	}
	return rows, nil
}

func (b *backend[T]) Count(ctx context.Context, sp porm.Spec) (int64, error) {
	rows, err := b.matching(porm.Spec{Where: sp.Where})
	return int64(len(rows)), err
}

func (b *backend[T]) AddMessages(ctx context.Context, msgs []event.Message) error {
	return b.db.write(ctx, func() error {
		for _, m := range msgs {
			if m.ID == "" {
				m.ID = ids.New("evt")
			}
			b.db.outbox = append(b.db.outbox, m)
		}
		return nil
	})
}
