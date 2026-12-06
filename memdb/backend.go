package memdb

import (
	"context"
	"reflect"
	"slices"
	"time"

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

// deleted reports whether a stored row is soft-deleted.
func (b *backend[T]) deleted(row T) bool {
	sd := b.s.SoftDelete
	return sd != nil && !b.s.Value(reflect.ValueOf(&row), sd).IsNil()
}

// checkUnique returns a conflict if another row has the same value in a
// unique column. The caller holds the lock.
func (b *backend[T]) checkUnique(m *T) error {
	k := b.pk(m)
	mv := reflect.ValueOf(m)
	for _, f := range b.s.Fields {
		if !f.Unique {
			continue
		}
		v := b.s.Value(mv, f).Interface()
		if isNull(v) {
			continue // like SQL, NULLs never collide
		}
		for rk, stored := range b.rows() {
			if rk == k {
				continue
			}
			row := stored.(T)
			if compare(b.s.Value(reflect.ValueOf(&row), f).Interface(), v) == 0 {
				return errs.Conflict("%s with %s %v already exists", b.s.Table, f.Column, v).WithDetail("column", f.Column)
			}
		}
	}
	return nil
}

func (b *backend[T]) rows() map[any]any { return b.db.table(b.s.Table) }

func (b *backend[T]) Find(ctx context.Context, id any) (*T, error) {
	k, err := b.key(id)
	if err != nil {
		return nil, err
	}
	var out *T
	err = b.db.read(func() error {
		v, ok := b.rows()[k]
		if !ok || b.deleted(v.(T)) {
			return model.NotFound(b.s, id)
		}
		stored := v.(T)
		c := b.copyRow(&stored)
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
		if err := b.checkUnique(m); err != nil {
			return err
		}
		b.rows()[k] = b.copyRow(m)
		return nil
	})
}

func (b *backend[T]) Update(ctx context.Context, m *T) error {
	return b.db.write(ctx, func() error {
		k := b.pk(m)
		stored, ok := b.rows()[k]
		if !ok || b.deleted(stored.(T)) {
			return model.NotFound(b.s, k)
		}
		if err := b.checkUnique(m); err != nil {
			return err
		}
		c := b.copyRow(m)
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
		if err := b.checkUnique(m); err != nil {
			return err
		}
		c := b.copyRow(m)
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
	sd := b.s.SoftDelete
	if sd == nil {
		return b.Purge(ctx, id)
	}
	k, err := b.key(id)
	if err != nil {
		return err
	}
	return b.db.write(ctx, func() error {
		v, ok := b.rows()[k]
		if !ok || b.deleted(v.(T)) {
			return model.NotFound(b.s, id)
		}
		row := v.(T)
		now := time.Now().UTC()
		b.s.Value(reflect.ValueOf(&row), sd).Set(reflect.ValueOf(&now))
		b.rows()[k] = row
		return nil
	})
}

func (b *backend[T]) Purge(ctx context.Context, id any) error {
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

func (b *backend[T]) Restore(ctx context.Context, id any) error {
	sd := b.s.SoftDelete
	if sd == nil {
		return errs.New(errs.KindUnknown, "porm: %s has no soft_delete column to restore", b.s.Table)
	}
	k, err := b.key(id)
	if err != nil {
		return err
	}
	return b.db.write(ctx, func() error {
		v, ok := b.rows()[k]
		if !ok || !b.deleted(v.(T)) {
			return model.NotFound(b.s, id)
		}
		row := v.(T)
		b.s.Value(reflect.ValueOf(&row), sd).Set(reflect.Zero(sd.Type))
		b.rows()[k] = row
		return nil
	})
}

func (b *backend[T]) InsertAll(ctx context.Context, ms []*T) error {
	return b.db.Tx(ctx, func(ctx context.Context) error {
		for _, m := range ms {
			if err := b.Insert(ctx, m); err != nil {
				return err
			}
		}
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
			if !sp.WithDeleted && b.deleted(c) {
				continue
			}
			row := reflect.ValueOf(&c)
			ok, err := pred(row)
			if err != nil {
				return err
			}
			if ok && (sp.After == nil || b.afterCursor(row, sp)) {
				cp := b.copyRow(&c)
				out = append(out, &cp)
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
	rows, err := b.matching(porm.Spec{Where: sp.Where, WithDeleted: sp.WithDeleted})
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

// copyRow returns a new T holding deep copies of m's mapped columns and
// nothing else, as a round trip through a database would: unmapped and
// unexported state (such as an aggregate's pending events) is dropped, and
// the copy shares no slices, maps or pointers with m.
func (b *backend[T]) copyRow(m *T) T {
	var out T
	src, dst := reflect.ValueOf(m).Elem(), reflect.ValueOf(&out).Elem()
	for _, f := range b.s.Fields {
		model.FieldAt(dst, f.Index).Set(deepCopy(model.FieldAt(src, f.Index)))
	}
	return out
}

// deepCopy copies v so the result shares no mutable memory with it.
// Unexported struct fields are copied by value.
func deepCopy(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type().Elem())
		n.Elem().Set(deepCopy(v.Elem()))
		return n
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			n.Index(i).Set(deepCopy(v.Index(i)))
		}
		return n
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			n.SetMapIndex(it.Key(), deepCopy(it.Value()))
		}
		return n
	case reflect.Array:
		n := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			n.Index(i).Set(deepCopy(v.Index(i)))
		}
		return n
	case reflect.Struct:
		n := reflect.New(v.Type()).Elem()
		n.Set(v)
		for i := range v.NumField() {
			if n.Field(i).CanSet() {
				n.Field(i).Set(deepCopy(v.Field(i)))
			}
		}
		return n
	default:
		return v
	}
}
