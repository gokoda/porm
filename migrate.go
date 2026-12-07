package porm

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/gokoda/plug/pg"
	"github.com/gokoda/porm/internal/model"
)

// Table is a model Migrate creates and keeps up to date, made by TableOf
// (or Outbox for the outbox table).
type Table struct {
	schema  *model.Schema
	indexes []index
	raw     string // Outbox: fixed DDL instead of a model
	name    string
	err     error
}

type index struct {
	name    string
	columns []string
	unique  bool
}

// TableOption adds to a Table.
type TableOption func(*Table)

// Index adds an index on columns, in order, to the table:
//
//	porm.TableOf[payrun.PayRun](porm.Index("status", "create_time"))
//
// Single-column indexes can be tagged on the field instead: `db:",index"`.
func Index(columns ...string) TableOption {
	return func(t *Table) { t.addIndex(columns, false) }
}

// UniqueIndex adds a unique index on columns. A single unique column can be
// tagged on the field instead: `db:",unique"`.
func UniqueIndex(columns ...string) TableOption {
	return func(t *Table) { t.addIndex(columns, true) }
}

func (t *Table) addIndex(columns []string, unique bool) {
	if t.err != nil {
		return
	}
	if len(columns) == 0 {
		t.err = fmt.Errorf("porm: %s: an index needs at least one column", t.name)
		return
	}
	for _, c := range columns {
		if t.schema.Column(c) == nil {
			t.err = fmt.Errorf("porm: %s: index on unknown column %q", t.name, c)
			return
		}
	}
	suffix := "idx"
	if unique {
		suffix = "key"
	}
	t.indexes = append(t.indexes, index{
		name:    t.bare() + "_" + strings.Join(columns, "_") + "_" + suffix,
		columns: slices.Clone(columns),
		unique:  unique,
	})
}

// bare returns the table name without its schema; index names start with it.
func (t *Table) bare() string {
	_, name, ok := strings.Cut(t.name, ".")
	if !ok {
		return t.name
	}
	return name
}

// qualify returns name in the table's schema, if it names one.
func (t *Table) qualify(name string) string {
	if schema, _, ok := strings.Cut(t.name, "."); ok {
		return schema + "." + name
	}
	return name
}

// TableOf describes the table of model T for Migrate: its columns, primary
// key, the indexes tagged on its fields and the ones opts add.
func TableOf[T any](opts ...TableOption) Table { return tableOf(reflect.TypeFor[T](), opts) }

func tableOf(rt reflect.Type, opts []TableOption) Table {
	s, err := model.OfType(rt, true)
	if err != nil {
		return Table{err: err}
	}
	t := Table{schema: s, name: s.Table}
	for _, f := range s.Fields {
		switch {
		case f.Unique && !f.PK:
			t.indexes = append(t.indexes, index{name: t.bare() + "_" + f.Column + "_key", columns: []string{f.Column}, unique: true})
		case f.Indexed:
			t.indexes = append(t.indexes, index{name: t.bare() + "_" + f.Column + "_idx", columns: []string{f.Column}})
		}
	}
	for _, o := range opts {
		o(&t)
	}
	return t
}

// Outbox is the transactional outbox table (see OutboxSQL), for Migrate.
func Outbox() Table { return Table{raw: OutboxSQL, name: OutboxTable} }

// Plan is what Migrate would change: the statements to run, in order, and
// warnings about differences it leaves alone.
type Plan struct {
	Statements []string
	Warnings   []string
}

// SQL returns the statements as one script, for a goose migration or a
// review.
func (p *Plan) SQL() string {
	if len(p.Statements) == 0 {
		return ""
	}
	return strings.Join(p.Statements, ";\n\n") + ";\n"
}

// Diff compares the database with tables and returns the statements that
// bring it up to date without running them. It only ever adds: tables,
// columns and indexes. A column whose type differs from the model's, or
// that is NOT NULL where the model can hold nil, is an error, since
// changing it may lose data; Diff never drops or renames anything, so a
// column the model no longer has stays, with a warning if it would make
// inserts fail.
func Diff(ctx context.Context, db *pg.DB, tables ...Table) (*Plan, error) {
	plan := &Plan{}
	var problems []error
	for _, t := range tables {
		if t.err != nil {
			return nil, t.err
		}
		cols, err := existingColumns(ctx, db, ident(t.name))
		if err != nil {
			return nil, err
		}
		if t.raw != "" {
			if cols == nil {
				plan.Statements = append(plan.Statements, strings.TrimSuffix(t.raw, ";"))
			}
			continue
		}
		defs, err := columnDefs(t.schema)
		if err != nil {
			return nil, err
		}
		if cols == nil {
			plan.Statements = append(plan.Statements, createTable(t.name, defs))
		} else {
			for _, d := range defs {
				have, ok := cols[d.name]
				if !ok {
					plan.Statements = append(plan.Statements, addColumn(t.name, d))
					continue
				}
				delete(cols, d.name)
				if d.canonical != "" && have.typ != d.canonical {
					problems = append(problems, fmt.Errorf("porm: %s.%s is %s in the database but the model wants %s; change it with a migration",
						t.name, d.name, have.typ, d.canonical))
				}
				if d.nullable && have.notNull && !d.pk {
					problems = append(problems, fmt.Errorf("porm: %s.%s is NOT NULL in the database but the model can hold nil; drop the constraint with a migration",
						t.name, d.name))
				}
			}
			for _, name := range sortedKeys(cols) {
				if c := cols[name]; c.notNull && !c.hasDefault {
					plan.Warnings = append(plan.Warnings, fmt.Sprintf("%s.%s is NOT NULL without a default and the model has no such field; inserts will fail until it is dropped or given a default", t.name, name))
				}
			}
		}
		for _, ix := range t.indexes {
			var exists bool
			if err := db.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, ident(t.qualify(ix.name))).Scan(&exists); err != nil {
				return nil, pg.Error(err)
			}
			if !exists {
				plan.Statements = append(plan.Statements, createIndex(t.name, ix))
			}
		}
	}
	if len(problems) > 0 {
		return plan, errors.Join(problems...)
	}
	return plan, nil
}

// Migrate creates the tables, columns and indexes Diff finds missing, in
// one transaction under a lock, so replicas starting together run it once.
// It refuses to run when Diff reports a conflicting column.
//
//	err := porm.Migrate(ctx, db,
//		porm.TableOf[employee.Employee](),
//		porm.TableOf[payrun.PayRun](porm.Index("status", "create_time")),
//		porm.Outbox(),
//	)
//
// Module's AutoMigrate runs it at start-up for every WithRepo model.
func Migrate(ctx context.Context, db *pg.DB, tables ...Table) error {
	_, err := migrate(ctx, db, tables)
	return err
}

func migrate(ctx context.Context, db *pg.DB, tables []Table) (*Plan, error) {
	var plan *Plan
	err := db.Tx(ctx, func(ctx context.Context) error {
		if err := db.TxLock(ctx, "porm.migrate"); err != nil {
			return err
		}
		if err := ensureSchema(ctx, db); err != nil {
			return err
		}
		var err error
		if plan, err = Diff(ctx, db, tables...); err != nil {
			return err
		}
		for _, stmt := range plan.Statements {
			if _, err := db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("porm: migrate: %w\n%s", err, stmt)
			}
		}
		return nil
	})
	return plan, err
}

// ensureSchema creates the first schema on the search path (POSTGRES_SCHEMA)
// when it doesn't exist yet, as pg.Migrate does for goose.
func ensureSchema(ctx context.Context, db *pg.DB) error {
	var current *string
	var path string
	if err := db.QueryRow(ctx, `SELECT current_schema(), current_setting('search_path')`).Scan(&current, &path); err != nil {
		return pg.Error(err)
	}
	if current != nil {
		return nil
	}
	for _, s := range strings.Split(path, ",") {
		s = strings.TrimSpace(s)
		if s == "" || s == `"$user"` {
			continue
		}
		if unquoted, ok := strings.CutPrefix(s, `"`); ok {
			s = strings.ReplaceAll(strings.TrimSuffix(unquoted, `"`), `""`, `"`)
		}
		if _, err := db.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+ident(s)); err != nil {
			return fmt.Errorf("porm: create schema %s: %w", s, err)
		}
		return nil
	}
	return nil
}

type column struct {
	typ        string
	notNull    bool
	hasDefault bool
}

// existingColumns returns the columns of table (a quoted, possibly
// schema-qualified name) as the search path finds it, or nil if there is no
// such table.
func existingColumns(ctx context.Context, db *pg.DB, table string) (map[string]column, error) {
	rows, err := db.Query(ctx, `
		SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, a.atthasdef
		FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped`, table)
	if err != nil {
		return nil, pg.Error(err)
	}
	defer rows.Close()
	var out map[string]column
	for rows.Next() {
		var name string
		var c column
		if err := rows.Scan(&name, &c.typ, &c.notNull, &c.hasDefault); err != nil {
			return nil, pg.Error(err)
		}
		if out == nil {
			out = map[string]column{}
		}
		out[name] = c
	}
	return out, pg.Error(rows.Err())
}

type columnDef struct {
	name      string
	ddl       string // the type as written in DDL
	canonical string // as format_type prints it; "" when the type was given by a tag
	nullable  bool
	pk        bool
	zero      string // the DEFAULT used when adding a NOT NULL column to existing rows
	collate   string
}

func columnDefs(s *model.Schema) ([]columnDef, error) {
	out := make([]columnDef, 0, len(s.Fields))
	for _, f := range s.Fields {
		d, err := columnFor(f)
		if err != nil {
			return nil, fmt.Errorf("porm: %s.%s: %w", s.Table, f.Column, err)
		}
		out = append(out, d)
	}
	return out, nil
}

var (
	timeType     = reflect.TypeFor[time.Time]()
	rawJSONType  = reflect.TypeFor[json.RawMessage]()
	valuerType   = reflect.TypeFor[driver.Valuer]()
	byteSlice    = reflect.TypeFor[[]byte]()
	errNoMapping = errors.New("no column type for this Go type; give one with `db:\",type=…\"`")
)

// columnFor derives f's column: the type from its Go type (or its type=
// tag), NOT NULL unless the Go type can hold nil.
func columnFor(f *model.Field) (columnDef, error) {
	d := columnDef{name: f.Column, pk: f.PK}
	t := f.Type
	if t.Kind() == reflect.Pointer {
		d.nullable = true
		t = t.Elem()
	}
	pgType, nullable, zero, err := typeFor(t)
	if f.SQLType != "" {
		d.ddl = f.SQLType
		d.nullable = d.nullable || err == nil && nullable
		if err == nil && (zero == "0" || zero == "false") {
			d.zero = zero // numbers and booleans fit most explicit types
		}
		return d, nil
	}
	if err != nil {
		return d, err
	}
	d.ddl, d.canonical, d.zero = pgType.ddl, pgType.canonical, zero
	d.nullable = d.nullable || nullable
	if f.PK && t.Kind() == reflect.String {
		d.collate = `"C"` // byte order, as Go compares strings, for stable cursors
	}
	return d, nil
}

type sqlType struct{ ddl, canonical string }

func typ(ddl, canonical string) sqlType {
	if canonical == "" {
		canonical = ddl
	}
	return sqlType{ddl, canonical}
}

// typeFor maps a non-pointer Go type to a column type, whether a nil value
// of it is stored as NULL, and its zero value in SQL.
func typeFor(t reflect.Type) (sqlType, bool, string, error) {
	switch {
	case t == timeType:
		return typ("timestamptz", "timestamp with time zone"), false, "'0001-01-01 00:00:00+00'", nil
	case t == rawJSONType:
		return typ("jsonb", ""), true, "", nil
	case t == byteSlice || t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		return typ("bytea", ""), true, "", nil
	case t.Implements(valuerType) || reflect.PointerTo(t).Implements(valuerType):
		return typ("text", ""), true, "", nil // a Valuer may write NULL, as ids.ID does for its zero value
	}
	switch t.Kind() {
	case reflect.String:
		return typ("text", ""), false, "''", nil
	case reflect.Bool:
		return typ("boolean", ""), false, "false", nil
	case reflect.Int8, reflect.Int16, reflect.Uint8:
		return typ("smallint", ""), false, "0", nil
	case reflect.Int32, reflect.Uint16:
		return typ("integer", ""), false, "0", nil
	case reflect.Int, reflect.Int64, reflect.Uint32:
		return typ("bigint", ""), false, "0", nil
	case reflect.Uint, reflect.Uint64:
		return typ("numeric(20)", "numeric(20,0)"), false, "0", nil
	case reflect.Float32:
		return typ("real", ""), false, "0", nil
	case reflect.Float64:
		return typ("double precision", ""), false, "0", nil
	case reflect.Struct:
		return typ("jsonb", ""), false, "'{}'", nil
	case reflect.Slice, reflect.Map, reflect.Interface:
		return typ("jsonb", ""), true, "", nil
	case reflect.Array:
		return typ("jsonb", ""), false, "'[]'", nil
	}
	return sqlType{}, false, "", errNoMapping
}

func (d columnDef) sql(adding bool) string {
	var b strings.Builder
	b.WriteString(ident(d.name) + " " + d.ddl)
	if d.collate != "" {
		b.WriteString(" COLLATE " + d.collate)
	}
	switch {
	case d.pk:
		b.WriteString(" PRIMARY KEY")
	case !d.nullable:
		b.WriteString(" NOT NULL")
		if adding && d.zero != "" {
			b.WriteString(" DEFAULT " + d.zero)
		}
	}
	return b.String()
}

func createTable(table string, defs []columnDef) string {
	lines := make([]string, len(defs))
	for i, d := range defs {
		lines[i] = "    " + d.sql(false)
	}
	return "CREATE TABLE IF NOT EXISTS " + ident(table) + " (\n" + strings.Join(lines, ",\n") + "\n)"
}

func addColumn(table string, d columnDef) string {
	return "ALTER TABLE " + ident(table) + " ADD COLUMN IF NOT EXISTS " + d.sql(true)
}

func createIndex(table string, ix index) string {
	cols := make([]string, len(ix.columns))
	for i, c := range ix.columns {
		cols[i] = ident(c)
	}
	kind := "INDEX"
	if ix.unique {
		kind = "UNIQUE INDEX"
	}
	return "CREATE " + kind + " IF NOT EXISTS " + ident(ix.name) + " ON " + ident(table) + " (" + strings.Join(cols, ", ") + ")"
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
