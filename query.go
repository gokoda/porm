package porm

import (
	"context"
	"reflect"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/porm/internal/model"
)

// DefaultPageSize is the page size of Page when no Limit is set.
const DefaultPageSize = 50

// Query is a SELECT being built. Each method returns a new Query, so a
// partly built query can be shared and extended safely.
type Query[T any] struct {
	r           *Repo[T]
	where       []Cond
	order       string
	limit       int
	after       string
	withDeleted bool
}

func (q *Query[T]) clone() *Query[T] {
	c := *q
	c.where = append([]Cond(nil), q.where...)
	return &c
}

// Where adds a condition, AND-ed with the others. Use ? for each argument;
// arguments are always sent as bound parameters, never formatted into SQL:
//
//	q.Where("status = ? AND created_at > ?", "draft", since)
//	q.Where("id = ANY(?)", ids)
func (q *Query[T]) Where(cond string, args ...any) *Query[T] {
	c := q.clone()
	c.where = append(c.where, Cond{SQL: cond, Args: args})
	return c
}

// Order sets the order as comma-separated mapped column names, each
// optionally followed by ASC or DESC: "created_at DESC, id".
func (q *Query[T]) Order(order string) *Query[T] {
	c := q.clone()
	c.order = order
	return c
}

// Limit caps the number of rows returned. Page uses it as the page size.
func (q *Query[T]) Limit(n int) *Query[T] {
	c := q.clone()
	c.limit = n
	return c
}

// After continues from a cursor returned in Page.Next. The query must keep
// the same Order that produced the cursor.
func (q *Query[T]) After(cursor string) *Query[T] {
	c := q.clone()
	c.after = cursor
	return c
}

// WithDeleted includes soft-deleted rows.
func (q *Query[T]) WithDeleted() *Query[T] {
	c := q.clone()
	c.withDeleted = true
	return c
}

// spec turns the query into a backend Spec. Pagination (a cursor, or
// paging) needs a total order, so the primary key is appended to it.
func (q *Query[T]) spec(paging bool) (Spec, error) {
	s := q.r.s
	order, err := model.ParseOrder(s, q.order)
	if err != nil {
		return Spec{}, errs.Wrap(err, errs.KindInvalid, "%s", err.Error())
	}
	sp := Spec{Where: q.where, Limit: q.limit, WithDeleted: q.withDeleted}
	if paging || q.after != "" {
		order = model.WithPK(s, order)
	}
	sp.Order = order
	if q.after != "" {
		vals, err := model.DecodeCursor(order, q.after)
		if err != nil {
			return Spec{}, errs.Invalid("invalid page cursor").WithCode("invalid_cursor")
		}
		sp.After = vals
	}
	return sp, nil
}

// All returns every matching row.
func (q *Query[T]) All(ctx context.Context) ([]*T, error) {
	sp, err := q.spec(false)
	if err != nil {
		return nil, err
	}
	rows, err := q.r.st.Select(ctx, sp)
	if err != nil {
		return nil, err
	}
	return q.r.loadAll(rows)
}

// First returns the first matching row, or an errs.KindNotFound error.
func (q *Query[T]) First(ctx context.Context) (*T, error) {
	sp, err := q.spec(false)
	if err != nil {
		return nil, err
	}
	sp.Limit = 1
	rows, err := q.r.st.Select(ctx, sp)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errs.NotFound("no matching %s", q.r.s.Table)
	}
	return q.r.load(rows[0])
}

// Count returns the number of matching rows, ignoring Order, Limit and After.
func (q *Query[T]) Count(ctx context.Context) (int64, error) {
	sp, err := q.spec(false)
	if err != nil {
		return 0, err
	}
	return q.r.st.Count(ctx, Spec{Where: sp.Where, WithDeleted: sp.WithDeleted})
}

// Exists reports whether any row matches.
func (q *Query[T]) Exists(ctx context.Context) (bool, error) {
	sp, err := q.spec(false)
	if err != nil {
		return false, err
	}
	sp.Order, sp.Limit = nil, 1
	rows, err := q.r.st.Select(ctx, sp)
	return len(rows) > 0, err
}

// Page is one page of results.
type Page[T any] struct {
	Items []*T
	// Next is the cursor for the following page, or "" on the last page.
	// Pass it to After with the same query.
	Next string
}

// Page returns up to Limit rows (DefaultPageSize if unset) in the query's
// order, with the primary key added as a tie-breaker, and a cursor for the
// next page. Pagination is keyset-based (no OFFSET): it stays fast on large
// tables and doesn't skip or repeat rows when others are inserted. Order
// columns must be NOT NULL.
func (q *Query[T]) Page(ctx context.Context) (Page[T], error) {
	size := q.limit
	if size <= 0 {
		size = DefaultPageSize
	}
	sp, err := q.spec(true)
	if err != nil {
		return Page[T]{}, err
	}
	sp.Limit = size + 1
	rows, err := q.r.st.Select(ctx, sp)
	if err != nil {
		return Page[T]{}, err
	}
	var p Page[T]
	if len(rows) > size {
		rows = rows[:size]
		next, err := model.EncodeCursor(q.r.s, sp.Order, reflect.ValueOf(rows[size-1])) // the stored row: cursors use its columns
		if err != nil {
			return Page[T]{}, err
		}
		p.Next = next
	}
	if p.Items, err = q.r.loadAll(rows); err != nil {
		return Page[T]{}, err
	}
	return p, nil
}
