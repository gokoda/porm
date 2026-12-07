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

// table is the in-memory porm.Store of one struct type. Rows are stored
// as pointers to private copies, keyed by their primary key converted to
// the pk field's type; a stored row is never changed, only replaced.
type table struct {
	db *DB
	s  *model.Schema
}

func (b *table) Tx(ctx context.Context, fn func(context.Context) error, opts ...pg.TxOption) error {
	return b.db.Tx(ctx, fn, opts...)
}

// key converts id to the pk field's type, so Find(ctx, 1) works for an
// int64 key.
func (b *table) key(id any) (any, error) {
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

func (b *table) pk(m any) any { return b.s.Value(reflect.ValueOf(m), b.s.PK).Interface() }

// deleted reports whether a stored row is soft-deleted.
func (b *table) deleted(row any) bool {
	sd := b.s.SoftDelete
	return sd != nil && !b.s.Value(reflect.ValueOf(row), sd).IsNil()
}

// checkUnique returns a conflict if another row has the same value in a
// unique column. The caller holds the lock.
func (b *table) checkUnique(m any) error {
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
			if compare(b.s.Value(reflect.ValueOf(stored), f).Interface(), v) == 0 {
				return errs.Conflict("%s with %s %v already exists", b.s.Table, f.Column, v).WithDetail("column", f.Column)
			}
		}
	}
	return nil
}

func (b *table) rows() map[any]any { return b.db.table(b.s.Table) }

func (b *table) Find(ctx context.Context, id any) (any, error) {
	k, err := b.key(id)
	if err != nil {
		return nil, err
	}
	var out any
	err = b.db.read(func() error {
		v, ok := b.rows()[k]
		if !ok || b.deleted(v) {
			return model.NotFound(b.s, id)
		}
		out = b.copyRow(v)
		return nil
	})
	return out, err
}

func (b *table) Insert(ctx context.Context, m any) error {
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

func (b *table) Update(ctx context.Context, m any) error {
	return b.db.write(ctx, func() error {
		k := b.pk(m)
		stored, ok := b.rows()[k]
		if !ok || b.deleted(stored) {
			return model.NotFound(b.s, k)
		}
		if err := b.checkUnique(m); err != nil {
			return err
		}
		c := b.copyRow(m)
		if v := b.s.Version; v != nil {
			cur := b.s.Value(reflect.ValueOf(m), v).Int()
			if b.s.Value(reflect.ValueOf(stored), v).Int() != cur {
				return model.VersionConflict(b.s, k)
			}
			b.s.Value(reflect.ValueOf(c), v).SetInt(cur + 1)
		}
		b.rows()[k] = c
		return nil
	})
}

func (b *table) Upsert(ctx context.Context, m any) (int64, error) {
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
				version = b.s.Value(reflect.ValueOf(stored), v).Int() + 1
			}
			b.s.Value(reflect.ValueOf(c), v).SetInt(version)
		}
		b.rows()[k] = c
		return nil
	})
	return version, err
}

func (b *table) Delete(ctx context.Context, id any) error {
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
		if !ok || b.deleted(v) {
			return model.NotFound(b.s, id)
		}
		row := b.copyRow(v)
		now := time.Now().UTC()
		b.s.Value(reflect.ValueOf(row), sd).Set(reflect.ValueOf(&now))
		b.rows()[k] = row
		return nil
	})
}

func (b *table) Purge(ctx context.Context, id any) error {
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

func (b *table) Restore(ctx context.Context, id any) error {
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
		if !ok || !b.deleted(v) {
			return model.NotFound(b.s, id)
		}
		row := b.copyRow(v)
		b.s.Value(reflect.ValueOf(row), sd).Set(reflect.Zero(sd.Type))
		b.rows()[k] = row
		return nil
	})
}

func (b *table) InsertAll(ctx context.Context, ms []any) error {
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
func (b *table) matching(sp porm.Spec) ([]any, error) {
	pred, err := compileWhere(b.s, sp.Where)
	if err != nil {
		return nil, err
	}
	var out []any
	err = b.db.read(func() error {
		for _, v := range b.rows() {
			if !sp.WithDeleted && b.deleted(v) {
				continue
			}
			row := reflect.ValueOf(v)
			ok, err := pred(row)
			if err != nil {
				return err
			}
			if ok && (sp.After == nil || b.afterCursor(row, sp)) {
				out = append(out, b.copyRow(v))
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
	slices.SortStableFunc(out, func(x, y any) int {
		return b.compareRows(reflect.ValueOf(x), reflect.ValueOf(y), order)
	})
	return out, nil
}

func (b *table) compareRows(x, y reflect.Value, order []model.OrderBy) int {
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
func (b *table) afterCursor(row reflect.Value, sp porm.Spec) bool {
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

func (b *table) Select(ctx context.Context, sp porm.Spec) ([]any, error) {
	rows, err := b.matching(sp)
	if err != nil {
		return nil, err
	}
	if sp.Limit > 0 && len(rows) > sp.Limit {
		rows = rows[:sp.Limit]
	}
	return rows, nil
}

func (b *table) Count(ctx context.Context, sp porm.Spec) (int64, error) {
	rows, err := b.matching(porm.Spec{Where: sp.Where, WithDeleted: sp.WithDeleted})
	return int64(len(rows)), err
}

func (b *table) AddMessages(ctx context.Context, msgs []event.Message) error {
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

// copyRow returns a new row holding deep copies of m's mapped columns and
// nothing else, as a round trip through a database would: unmapped and
// unexported state (such as an aggregate's pending events) is dropped, and
// the copy shares no slices, maps or pointers with m.
func (b *table) copyRow(m any) any {
	out := reflect.New(b.s.Type)
	src, dst := reflect.ValueOf(m).Elem(), out.Elem()
	for _, f := range b.s.Fields {
		model.FieldAt(dst, f.Index).Set(model.DeepCopy(model.FieldAt(src, f.Index)))
	}
	return out.Interface()
}
