package porm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/core/event"
	"github.com/gokoda/ids"
	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm/internal/model"
)

// pgBackend is the Postgres Backend.
type pgBackend[T any] struct {
	db    *pg.DB
	s     *model.Schema
	table string // quoted
}

func newPGBackend[T any](db *pg.DB, s *model.Schema) *pgBackend[T] {
	return &pgBackend[T]{db: db, s: s, table: ident(s.Table)}
}

func (b *pgBackend[T]) Tx(ctx context.Context, fn func(context.Context) error, opts ...pg.TxOption) error {
	return b.db.Tx(ctx, fn, opts...)
}

// alive is " AND <soft_delete> IS NULL" for soft-deleting models, else "".
func (b *pgBackend[T]) alive() string {
	if sd := b.s.SoftDelete; sd != nil {
		return " AND " + ident(sd.Column) + " IS NULL"
	}
	return ""
}

func (b *pgBackend[T]) Find(ctx context.Context, id any) (*T, error) {
	sql := "SELECT " + columnList(b.s) + " FROM " + b.table + " WHERE " + ident(b.s.PK.Column) + " = $1" + b.alive()
	rows, err := b.query(ctx, sql, id)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, model.NotFound(b.s, id)
	}
	return rows[0], nil
}

func (b *pgBackend[T]) Select(ctx context.Context, sp Spec) ([]*T, error) {
	sql, args, err := selectSQL(b.s, sp, false)
	if err != nil {
		return nil, errs.Wrap(err, errs.KindUnknown, "%s", err.Error())
	}
	return b.query(ctx, sql, args...)
}

func (b *pgBackend[T]) Count(ctx context.Context, sp Spec) (int64, error) {
	sql, args, err := selectSQL(b.s, sp, true)
	if err != nil {
		return 0, errs.Wrap(err, errs.KindUnknown, "%s", err.Error())
	}
	var n int64
	err = b.db.QueryRow(ctx, sql, args...).Scan(&n)
	return n, err
}

// query runs sql and scans every row, whose columns must be the schema's
// columns in order.
func (b *pgBackend[T]) query(ctx context.Context, sql string, args ...any) ([]*T, error) {
	rows, err := b.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*T
	for rows.Next() {
		m := new(T)
		ptr := reflect.ValueOf(m)
		dest := make([]any, len(b.s.Fields))
		for i, f := range b.s.Fields {
			dest[i] = b.s.Addr(ptr, f)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (b *pgBackend[T]) values(m *T) []any {
	ptr := reflect.ValueOf(m)
	vals := make([]any, len(b.s.Fields))
	for i, f := range b.s.Fields {
		vals[i] = b.s.Value(ptr, f).Interface()
	}
	return vals
}

func (b *pgBackend[T]) Insert(ctx context.Context, m *T) error {
	sql := "INSERT INTO " + b.table + " (" + columnList(b.s) + ") VALUES (" + placeholders(1, len(b.s.Fields)) + ")"
	_, err := b.db.Exec(ctx, sql, b.values(m)...)
	return err
}

func (b *pgBackend[T]) Update(ctx context.Context, m *T) error {
	ptr := reflect.ValueOf(m)
	id := b.s.Value(ptr, b.s.PK).Interface()
	var sets []string
	var args []any
	for _, f := range b.s.Fields {
		if f.PK || f.Version {
			continue
		}
		args = append(args, b.s.Value(ptr, f).Interface())
		sets = append(sets, ident(f.Column)+" = $"+strconv.Itoa(len(args)))
	}
	args = append(args, id)
	where := ident(b.s.PK.Column) + " = $" + strconv.Itoa(len(args)) + b.alive()
	if v := b.s.Version; v != nil {
		cur := b.s.Value(ptr, v).Int()
		args = append(args, cur+1)
		sets = append(sets, ident(v.Column)+" = $"+strconv.Itoa(len(args)))
		args = append(args, cur)
		where += " AND " + ident(v.Column) + " = $" + strconv.Itoa(len(args))
	}
	if len(sets) == 0 {
		return nil // only a primary key: nothing to update
	}
	tag, err := b.db.Exec(ctx, "UPDATE "+b.table+" SET "+strings.Join(sets, ", ")+" WHERE "+where, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var exists bool
	if err := b.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+b.table+" WHERE "+ident(b.s.PK.Column)+" = $1"+b.alive()+")", id).Scan(&exists); err != nil {
		return err
	}
	if exists && b.s.Version != nil {
		return model.VersionConflict(b.s, id)
	}
	return model.NotFound(b.s, id)
}

func (b *pgBackend[T]) Upsert(ctx context.Context, m *T) (int64, error) {
	vals := b.values(m)
	var sets []string
	for i, f := range b.s.Fields {
		switch {
		case f.PK:
		case f.Version:
			vals[i] = int64(1)
			sets = append(sets, ident(f.Column)+" = "+b.table+"."+ident(f.Column)+" + 1")
		default:
			sets = append(sets, ident(f.Column)+" = EXCLUDED."+ident(f.Column))
		}
	}
	sql := "INSERT INTO " + b.table + " (" + columnList(b.s) + ") VALUES (" + placeholders(1, len(vals)) + ")" +
		" ON CONFLICT (" + ident(b.s.PK.Column) + ") DO "
	if len(sets) == 0 {
		sql += "NOTHING"
	} else {
		sql += "UPDATE SET " + strings.Join(sets, ", ")
	}
	if b.s.Version == nil {
		_, err := b.db.Exec(ctx, sql, vals...)
		return 0, err
	}
	var v int64
	err := b.db.QueryRow(ctx, sql+" RETURNING "+ident(b.s.Version.Column), vals...).Scan(&v)
	return v, err
}

func (b *pgBackend[T]) Delete(ctx context.Context, id any) error {
	sd := b.s.SoftDelete
	if sd == nil {
		return b.Purge(ctx, id)
	}
	return b.affectOne(ctx, id, "UPDATE "+b.table+" SET "+ident(sd.Column)+" = now() WHERE "+
		ident(b.s.PK.Column)+" = $1 AND "+ident(sd.Column)+" IS NULL")
}

func (b *pgBackend[T]) Purge(ctx context.Context, id any) error {
	return b.affectOne(ctx, id, "DELETE FROM "+b.table+" WHERE "+ident(b.s.PK.Column)+" = $1")
}

func (b *pgBackend[T]) Restore(ctx context.Context, id any) error {
	sd := b.s.SoftDelete
	if sd == nil {
		return errs.New(errs.KindUnknown, "porm: %s has no soft_delete column to restore", b.s.Table)
	}
	return b.affectOne(ctx, id, "UPDATE "+b.table+" SET "+ident(sd.Column)+" = NULL WHERE "+
		ident(b.s.PK.Column)+" = $1 AND "+ident(sd.Column)+" IS NOT NULL")
}

// affectOne runs a statement keyed by id and reports not found if no row changed.
func (b *pgBackend[T]) affectOne(ctx context.Context, id any, sql string) error {
	tag, err := b.db.Exec(ctx, sql, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return model.NotFound(b.s, id)
	}
	return nil
}

// maxParams keeps multi-row inserts under Postgres's 65535-parameter limit.
const maxParams = 60000

func (b *pgBackend[T]) InsertAll(ctx context.Context, ms []*T) error {
	cols := len(b.s.Fields)
	perStmt := max(1, maxParams/cols)
	for start := 0; start < len(ms); start += perStmt {
		chunk := ms[start:min(start+perStmt, len(ms))]
		var sb strings.Builder
		sb.WriteString("INSERT INTO " + b.table + " (" + columnList(b.s) + ") VALUES ")
		args := make([]any, 0, len(chunk)*cols)
		for i, m := range chunk {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(" + placeholders(len(args)+1, cols) + ")")
			args = append(args, b.values(m)...)
		}
		if _, err := b.db.Exec(ctx, sb.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

func (b *pgBackend[T]) AddMessages(ctx context.Context, msgs []event.Message) error {
	return addMessages(ctx, b.db, msgs)
}

// addMessages inserts messages into the outbox table in one statement,
// assigning IDs to messages without one.
func addMessages(ctx context.Context, db *pg.DB, msgs []event.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	const perRow = 6
	var sb strings.Builder
	sb.WriteString("INSERT INTO " + ident(OutboxTable) + " (id, name, key, occurred_at, headers, data) VALUES ")
	args := make([]any, 0, len(msgs)*perRow)
	for i, m := range msgs {
		if m.ID == "" {
			m.ID = ids.New("evt")
		}
		headers := m.Headers
		if headers == nil {
			headers = map[string]string{}
		}
		h, err := json.Marshal(headers)
		if err != nil {
			return err
		}
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString("(" + placeholders(len(args)+1, perRow) + ")")
		args = append(args, m.ID, m.Name, m.Key, m.Time, h, m.Data)
	}
	_, err := db.Exec(ctx, sb.String(), args...)
	if err == nil {
		// Wake the relay; inside a transaction Postgres delivers it on commit.
		_, err = db.Exec(ctx, "SELECT pg_notify($1, '')", outboxChannel)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" { // undefined_table
		return errs.Wrap(err, errs.KindUnknown, "the %s table does not exist: add porm.OutboxSQL to your migrations", OutboxTable)
	}
	return err
}
