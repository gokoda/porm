// Package model maps Go structs to tables for porm and porm/memdb: column
// names from `db` tags, the primary key and version columns, table names,
// ORDER BY parsing and pagination cursors.
package model

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode"
	"unsafe"
)

// Field is one mapped column.
type Field struct {
	GoName     string // the struct field's name
	Column     string
	Index      []int // reflect field index path, through embedded structs
	Type       reflect.Type
	PK         bool
	Version    bool
	Unique     bool   // memdb enforces it; Postgres enforces its own constraints
	SoftDelete bool   // a *time.Time set by Delete; rows where it is set are hidden
	Created    bool   // a time.Time set on insert when zero
	Updated    bool   // a time.Time set on every insert and update
	Indexed    bool   // porm.Migrate creates an index on the column
	SQLType    string // the column type porm.Migrate uses instead of the one it derives
}

// Schema is the mapping of one struct type.
type Schema struct {
	Type       reflect.Type // the struct type
	Table      string       // as returned by TableName or derived from the type name
	Fields     []*Field     // in declaration order
	PK         *Field       // nil if the struct has no pk column
	Version    *Field       // nil if the struct has no version column
	SoftDelete *Field       // nil if the struct has no soft_delete column
	Created    *Field       // nil if the struct has no created column
	Updated    *Field       // nil if the struct has no updated column
	byCol      map[string]*Field
}

// Column returns the field mapped to column, or nil.
func (s *Schema) Column(name string) *Field { return s.byCol[name] }

// Columns returns every column name in declaration order.
func (s *Schema) Columns() []string {
	out := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.Column
	}
	return out
}

// Value returns the settable value of f in the struct pointed to by ptr,
// even when f (or a struct it is embedded through) is unexported.
func (s *Schema) Value(ptr reflect.Value, f *Field) reflect.Value {
	return FieldAt(ptr.Elem(), f.Index)
}

// Addr returns a pointer to f in the struct pointed to by ptr, for scanning.
func (s *Schema) Addr(ptr reflect.Value, f *Field) any {
	return s.Value(ptr, f).Addr().Interface()
}

// FieldAt follows index from the addressable struct v. reflect refuses to
// read or set unexported fields; mapping a model's private state is the
// point of porm, so each step is re-made through its address, which drops
// that restriction without copying.
func FieldAt(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		v = v.Field(i)
		if !v.CanSet() && v.CanAddr() {
			v = reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
		}
	}
	return v
}

// TableNamer lets a model choose its table name.
type TableNamer interface{ TableName() string }

var cache sync.Map // reflect.Type → *Schema or error

// Of returns the schema of struct type T. requirePK makes a struct without a
// pk column an error (repositories need one; Raw doesn't).
func Of[T any](requirePK bool) (*Schema, error) {
	return OfType(reflect.TypeFor[T](), requirePK)
}

// OfType is Of for a reflect.Type.
func OfType(t reflect.Type, requirePK bool) (*Schema, error) {
	var s *Schema
	if v, ok := cache.Load(t); ok {
		if err, isErr := v.(error); isErr {
			return nil, err
		}
		s = v.(*Schema)
	} else {
		var err error
		s, err = build(t)
		if err != nil {
			cache.Store(t, err)
			return nil, err
		}
		cache.Store(t, s)
	}
	if requirePK && s.PK == nil {
		return nil, fmt.Errorf("porm: %s has no primary key; tag one field `db:\"…,pk\"` or embed ddd.Root", t)
	}
	return s, nil
}

func build(t reflect.Type) (*Schema, error) {
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("porm: %s is not a struct", t)
	}
	s := &Schema{Type: t, byCol: map[string]*Field{}}
	if err := walk(t, nil, s); err != nil {
		return nil, err
	}
	if len(s.Fields) == 0 {
		return nil, fmt.Errorf("porm: %s has no mapped fields", t)
	}
	s.Table = tableName(t)
	return s, nil
}

func walk(t reflect.Type, index []int, s *Schema) error {
	for i := range t.NumField() {
		sf := t.Field(i)
		tag, tagged := sf.Tag.Lookup("db")
		if !tagged {
			tag, tagged = KnownTag(t, sf.Name)
		}
		if tag == "-" {
			continue
		}
		idx := append(append([]int(nil), index...), i)
		if sf.Anonymous && !tagged {
			ft := sf.Type
			if ft.Kind() == reflect.Pointer {
				return fmt.Errorf("porm: %s embeds *%s; embed the struct by value", t, ft.Elem())
			}
			if ft.Kind() == reflect.Struct {
				if err := walk(ft, idx, s); err != nil {
					return err
				}
				continue
			}
		}
		if !tagged && !Storable(sf.Type) {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if name == "" {
			name = Snake(sf.Name)
		}
		f := &Field{GoName: sf.Name, Column: name, Index: idx, Type: sf.Type}
		for _, o := range splitOptions(opts) {
			o = strings.TrimSpace(o)
			if typ, ok := strings.CutPrefix(o, "type="); ok {
				if typ = strings.TrimSpace(typ); typ == "" {
					return fmt.Errorf("porm: %s.%s: empty type= option", t, sf.Name)
				}
				f.SQLType = typ
				continue
			}
			switch o {
			case "":
			case "pk":
				f.PK = true
			case "version":
				f.Version = true
			case "unique":
				f.Unique = true
			case "soft_delete":
				f.SoftDelete = true
			case "created":
				f.Created = true
			case "updated":
				f.Updated = true
			case "index":
				f.Indexed = true
			default:
				return fmt.Errorf("porm: %s.%s: unknown db tag option %q", t, sf.Name, o)
			}
		}
		if _, dup := s.byCol[name]; dup {
			return fmt.Errorf("porm: %s maps column %q twice", t, name)
		}
		if f.PK {
			if s.PK != nil {
				return fmt.Errorf("porm: %s has more than one pk column; composite keys are not supported", t)
			}
			s.PK = f
		}
		if f.Version {
			if k := f.Type.Kind(); k < reflect.Int || k > reflect.Int64 {
				return fmt.Errorf("porm: %s: version column %q must be an integer", t, name)
			}
			if s.Version != nil {
				return fmt.Errorf("porm: %s has more than one version column", t)
			}
			s.Version = f
		}
		if f.SoftDelete {
			if f.Type != reflect.TypeFor[*time.Time]() {
				return fmt.Errorf("porm: %s: soft_delete column %q must be a *time.Time", t, name)
			}
			if s.SoftDelete != nil {
				return fmt.Errorf("porm: %s has more than one soft_delete column", t)
			}
			s.SoftDelete = f
		}
		for _, role := range []struct {
			on   bool
			slot **Field
			name string
		}{{f.Created, &s.Created, "created"}, {f.Updated, &s.Updated, "updated"}} {
			if !role.on {
				continue
			}
			if f.Type != reflect.TypeFor[time.Time]() {
				return fmt.Errorf("porm: %s: %s column %q must be a time.Time", t, role.name, name)
			}
			if *role.slot != nil {
				return fmt.Errorf("porm: %s has more than one %s column", t, role.name)
			}
			*role.slot = f
		}
		s.byCol[name] = f
		s.Fields = append(s.Fields, f)
	}
	return nil
}

// splitOptions splits tag options on commas outside parentheses, so
// type=numeric(20,2) stays one option.
func splitOptions(s string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range s {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

// KnownTag returns the tag porm gives a field of a struct it knows, so
// core's domain types carry no persistence tags: ddd.Root's id, version and
// times and ddd.Entity's id. Their pending events are never stored.
func KnownTag(t reflect.Type, field string) (string, bool) {
	if t.PkgPath() != dddPkg {
		return "", false
	}
	switch {
	case t.Name() == "Root":
		tag, ok := rootTags[field]
		return tag, ok
	case strings.HasPrefix(t.Name(), "Entity[") && field == "id":
		return "id,pk", true
	}
	return "", false
}

const dddPkg = "github.com/gokoda/core/ddd"

var rootTags = map[string]string{
	"id":         "id,pk",
	"version":    "version,version",
	"createTime": "create_time,created",
	"updateTime": "update_time,updated",
	"deleteTime": "delete_time,soft_delete",
	"events":     "-",
}

// Storable reports whether an untagged field holds data rather than
// machinery: functions, channels and sync primitives are skipped.
func Storable(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return false
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() != "sync" && t.PkgPath() != "sync/atomic"
}

func tableName(t reflect.Type) string {
	if n, ok := reflect.New(t).Interface().(TableNamer); ok {
		return n.TableName()
	}
	if n, ok := reflect.Zero(t).Interface().(TableNamer); ok {
		return n.TableName()
	}
	return Plural(Snake(t.Name()))
}

// Snake converts a Go name to snake_case: PayRunID → pay_run_id.
func Snake(name string) string {
	rs := []rune(name)
	var b strings.Builder
	for i, r := range rs {
		if unicode.IsUpper(r) {
			prevLower := i > 0 && (unicode.IsLower(rs[i-1]) || unicode.IsDigit(rs[i-1]))
			nextLower := i > 0 && i+1 < len(rs) && unicode.IsLower(rs[i+1]) && unicode.IsUpper(rs[i-1])
			if prevLower || nextLower {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// Plural returns a simple English plural of a snake_case name: pay_run →
// pay_runs, category → categories, status → statuses.
func Plural(s string) string {
	switch {
	case strings.HasSuffix(s, "s"), strings.HasSuffix(s, "x"), strings.HasSuffix(s, "z"),
		strings.HasSuffix(s, "ch"), strings.HasSuffix(s, "sh"):
		return s + "es"
	case strings.HasSuffix(s, "y") && len(s) > 1 && !strings.ContainsRune("aeiou", rune(s[len(s)-2])):
		return s[:len(s)-1] + "ies"
	default:
		return s + "s"
	}
}

// OrderBy is one ORDER BY term.
type OrderBy struct {
	Field *Field
	Desc  bool
}

// ParseOrder parses "created_at DESC, id" into terms. Only mapped column
// names and ASC/DESC are accepted, which keeps ORDER BY free of injected SQL.
func ParseOrder(s *Schema, order string) ([]OrderBy, error) {
	var out []OrderBy
	for term := range strings.SplitSeq(order, ",") {
		parts := strings.Fields(term)
		if len(parts) == 0 {
			continue
		}
		if len(parts) > 2 {
			return nil, fmt.Errorf("porm: order %q: want \"column [ASC|DESC]\"", strings.TrimSpace(term))
		}
		f := s.Column(parts[0])
		if f == nil {
			return nil, fmt.Errorf("porm: order: %s has no column %q", s.Table, parts[0])
		}
		desc := false
		if len(parts) == 2 {
			switch strings.ToUpper(parts[1]) {
			case "ASC":
			case "DESC":
				desc = true
			default:
				return nil, fmt.Errorf("porm: order %q: want ASC or DESC", strings.TrimSpace(term))
			}
		}
		out = append(out, OrderBy{Field: f, Desc: desc})
	}
	return out, nil
}

// WithPK appends the primary key to order (ascending) unless it is already
// there, so the order is total, as keyset pagination needs.
func WithPK(s *Schema, order []OrderBy) []OrderBy {
	for _, o := range order {
		if o.Field.PK {
			return order
		}
	}
	return append(append([]OrderBy(nil), order...), OrderBy{Field: s.PK})
}

// ErrBadCursor is returned for a cursor that can't be decoded.
var ErrBadCursor = errors.New("porm: invalid cursor")

// EncodeCursor encodes the order-column values of the last row of a page.
func EncodeCursor(s *Schema, order []OrderBy, ptr reflect.Value) (string, error) {
	vals := make([]any, len(order))
	for i, o := range order {
		vals[i] = s.Value(ptr, o.Field).Interface()
	}
	b, err := json.Marshal(vals)
	if err != nil {
		return "", fmt.Errorf("porm: encode cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// DecodeCursor decodes a cursor into typed values, one per order term.
func DecodeCursor(order []OrderBy, cursor string) ([]any, error) {
	b, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, ErrBadCursor
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil || len(raw) != len(order) {
		return nil, ErrBadCursor
	}
	out := make([]any, len(order))
	for i, o := range order {
		v := reflect.New(o.Field.Type)
		if err := json.Unmarshal(raw[i], v.Interface()); err != nil {
			return nil, ErrBadCursor
		}
		out[i] = v.Elem().Interface()
	}
	return out, nil
}

// DeepCopy copies v so the result shares no mutable memory with it.
// Unexported struct fields are copied by value.
func DeepCopy(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		n := reflect.New(v.Type().Elem())
		n.Elem().Set(DeepCopy(v.Elem()))
		return n
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			n.Index(i).Set(DeepCopy(v.Index(i)))
		}
		return n
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		n := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			n.SetMapIndex(it.Key(), DeepCopy(it.Value()))
		}
		return n
	case reflect.Array:
		n := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			n.Index(i).Set(DeepCopy(v.Index(i)))
		}
		return n
	case reflect.Struct:
		n := reflect.New(v.Type()).Elem()
		n.Set(v)
		for i := range v.NumField() {
			if n.Field(i).CanSet() {
				n.Field(i).Set(DeepCopy(v.Field(i)))
			}
		}
		return n
	default:
		return v
	}
}
