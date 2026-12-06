package porm

import (
	"context"
	"reflect"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm/internal/model"
)

// Raw runs any SQL, with $1, $2 … placeholders, and scans each row into a
// new T by column name, for joins, aggregates and anything else the query
// builder can't express. T needs no primary key; every result column must
// map to a field of T. It joins the transaction in ctx.
//
//	type total struct {
//		Status string `db:"status"`
//		N      int64  `db:"n"`
//	}
//	totals, err := porm.Raw[total](ctx, db, `SELECT status, count(*) AS n FROM pay_runs GROUP BY status`)
func Raw[T any](ctx context.Context, db *pg.DB, sql string, args ...any) ([]*T, error) {
	s, err := model.Of[T](false)
	if err != nil {
		return nil, err
	}
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	fds := rows.FieldDescriptions()
	fields := make([]*model.Field, len(fds))
	for i, fd := range fds {
		if fields[i] = s.Column(fd.Name); fields[i] == nil {
			return nil, errs.New(errs.KindUnknown, "porm.Raw: result column %q has no field in %s", fd.Name, s.Type)
		}
	}
	var out []*T
	for rows.Next() {
		m := new(T)
		ptr := reflect.ValueOf(m)
		dest := make([]any, len(fields))
		for i, f := range fields {
			dest[i] = s.Addr(ptr, f)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
