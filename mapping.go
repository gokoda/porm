package porm

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/gokoda/core/event"
	"github.com/gokoda/porm/internal/model"
)

// Aggregate is the record side of ddd.Root: embed it in a persistence
// record and porm copies the aggregate's ID, version and times to and from
// it.
//
//	type PayRun struct {
//		porm.Aggregate
//		Period string `db:",unique"`
//	}
type Aggregate struct {
	ID         string     `db:"id,pk"`
	Version    int64      `db:"version,version"`
	CreateTime time.Time  `db:"create_time,created"`
	UpdateTime time.Time  `db:"update_time,updated"`
	DeleteTime *time.Time `db:"delete_time,soft_delete"`
}

// RepoOption configures a repository: Via, WithEncoder, and with WithRepo,
// the TableOptions AutoMigrate uses.
type RepoOption interface{ applyRepo(*repoConfig) }

type repoConfig struct {
	record  reflect.Type
	table   []TableOption
	encoder event.Encoder
}

type encoderOption struct{ e event.Encoder }

func (o encoderOption) applyRepo(c *repoConfig) { c.encoder = o.e }

// WithEncoder encodes the events Save writes to the outbox with e instead
// of as JSON; an event e skips (event.ErrSkip) isn't written. WithRepo
// passes the service's event.Encoder, such as the catalog of
// github.com/gokoda/plug/events, when there is one.
func WithEncoder(e event.Encoder) RepoOption { return encoderOption{e} }

func (o TableOption) applyRepo(c *repoConfig) { c.table = append(c.table, o) }

type viaOption struct{ t reflect.Type }

func (o viaOption) applyRepo(c *repoConfig) { c.record = o.t }

// Via stores a domain type through the persistence record R, so the domain
// stays free of tags and of porm. The repository still takes and returns
// the domain type; R is the table: its fields and tags give the columns,
// queries name its columns, and Migrate creates it.
//
//	porm.NewRepo[payrun.PayRun](db, porm.Via[records.PayRun]())
//
// porm copies between the two by field name, ignoring case and
// underscores, so the domain's private totalMinor fills the record's
// TotalMinor; ddd.Root fills an embedded Aggregate. Values convert between
// named types with the same underlying kind (payrun.Status ↔ string),
// through pointers, slices, arrays and maps, and between structs field by
// field (payrun.Payslip ↔ records.Payslip); everything is copied, never
// shared. Every field must have its counterpart, or the repository refuses
// to start, naming the field, so nothing is silently dropped.
//
// For fields that don't line up one to one, *R can have either or both of
//
//	func (r *R) FromDomain(d *payrun.PayRun) error // after porm's copy into r
//	func (r *R) ToDomain(d *payrun.PayRun) error   // after porm's copy into d
//
// (the error results are optional): domain fields without a record field
// are then allowed if ToDomain exists, which restores them through the
// domain's own API, and record fields without a domain field if FromDomain
// exists, which fills them.
func Via[R any]() RepoOption { return viaOption{reflect.TypeFor[R]()} }

func collect(opts []RepoOption) repoConfig {
	var c repoConfig
	for _, o := range opts {
		if o != nil {
			o.applyRepo(&c)
		}
	}
	return c
}

// mapping copies between a domain type and its record type.
type mapping struct {
	domain, record     reflect.Type
	toRecord, toDomain []fieldCopy
	fromHook, toHook   int // method index on *record, or -1
	fromErr, toErr     bool
}

type fieldCopy struct {
	dst, src []int
	conv     convFunc
}

type convFunc func(dst, src reflect.Value)

func newMapping(domain, record reflect.Type) (*mapping, error) {
	if domain.Kind() != reflect.Struct || record.Kind() != reflect.Struct {
		return nil, fmt.Errorf("porm: Via maps structs; got %s and %s", domain, record)
	}
	m := &mapping{domain: domain, record: record}
	var err error
	if m.fromHook, m.fromErr, err = hook(record, "FromDomain", domain); err != nil {
		return nil, err
	}
	if m.toHook, m.toErr, err = hook(record, "ToDomain", domain); err != nil {
		return nil, err
	}
	ds, err := flatten(domain)
	if err != nil {
		return nil, err
	}
	rs, err := flatten(record)
	if err != nil {
		return nil, err
	}
	seen := map[[2]reflect.Type]bool{}
	var problems []string
	for _, d := range ds {
		r, ok := find(rs, d.key)
		if !ok {
			if m.toHook < 0 {
				problems = append(problems, fmt.Sprintf("%s.%s has no field in %s (add one, or restore it in ToDomain)", domain, d.name, record))
			}
			continue
		}
		to, err := convFor(r.typ, d.typ, seen)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s.%s → %s.%s: %v", domain, d.name, record, r.name, err))
			continue
		}
		from, err := convFor(d.typ, r.typ, seen)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s.%s → %s.%s: %v", record, r.name, domain, d.name, err))
			continue
		}
		m.toRecord = append(m.toRecord, fieldCopy{dst: r.index, src: d.index, conv: to})
		m.toDomain = append(m.toDomain, fieldCopy{dst: d.index, src: r.index, conv: from})
	}
	for _, r := range rs {
		if _, ok := find(ds, r.key); !ok && m.fromHook < 0 {
			problems = append(problems, fmt.Sprintf("%s.%s has no field in %s (remove it, or fill it in FromDomain)", record, r.name, domain))
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("porm: cannot map %s to %s:\n\t%s", domain, record, strings.Join(problems, "\n\t"))
	}
	return m, nil
}

// hook finds the optional method name(*D) [error] on *record.
func hook(record reflect.Type, name string, domain reflect.Type) (int, bool, error) {
	meth, ok := reflect.PointerTo(record).MethodByName(name)
	if !ok {
		return -1, false, nil
	}
	t := meth.Type // includes the receiver
	errType := reflect.TypeFor[error]()
	if t.NumIn() != 2 || t.In(1) != reflect.PointerTo(domain) || t.NumOut() > 1 || t.NumOut() == 1 && t.Out(0) != errType {
		return -1, false, fmt.Errorf("porm: %s.%s must be func(*%s) or func(*%s) error", record, name, domain, domain)
	}
	return meth.Index, t.NumOut() == 1, nil
}

func (m *mapping) callHook(rec reflect.Value, idx int, withErr bool, d reflect.Value) error {
	out := rec.Method(idx).Call([]reflect.Value{d})
	if withErr && !out[0].IsNil() {
		return out[0].Interface().(error)
	}
	return nil
}

// toRow returns a new record holding copies of d's fields.
func (m *mapping) toRow(d any) (any, error) {
	dv := reflect.ValueOf(d)
	rec := reflect.New(m.record)
	copyFields(rec.Elem(), dv.Elem(), m.toRecord)
	if m.fromHook >= 0 {
		if err := m.callHook(rec, m.fromHook, m.fromErr, dv); err != nil {
			return nil, err
		}
	}
	return rec.Interface(), nil
}

// fill copies rec's fields into the domain value d points to.
func (m *mapping) fill(d any, rec any) error {
	dv, rv := reflect.ValueOf(d), reflect.ValueOf(rec)
	copyFields(dv.Elem(), rv.Elem(), m.toDomain)
	if m.toHook >= 0 {
		return m.callHook(rv, m.toHook, m.toErr, dv)
	}
	return nil
}

// domainField returns the domain field copied to or from the record field
// rf, or nil.
func (m *mapping) domainField(rf *model.Field) *model.Field {
	if rf == nil {
		return nil
	}
	for _, c := range m.toDomain {
		if slices.Equal(c.src, rf.Index) {
			t := m.domain
			for _, i := range c.dst {
				t = t.Field(i).Type
			}
			return &model.Field{GoName: rf.GoName, Column: rf.Column, Index: c.dst, Type: t}
		}
	}
	return nil
}

func copyFields(dst, src reflect.Value, copies []fieldCopy) {
	for _, c := range copies {
		c.conv(model.FieldAt(dst, c.dst), model.FieldAt(src, c.src))
	}
}

type leaf struct {
	key, name string // key: the lower-case name without underscores
	index     []int
	typ       reflect.Type
}

// flatten lists t's fields as porm maps them: through embedded structs,
// skipping `db:"-"`, machinery such as funcs, and ddd.Root's events.
func flatten(t reflect.Type) ([]leaf, error) {
	var out []leaf
	var walk func(t reflect.Type, index []int) error
	walk = func(t reflect.Type, index []int) error {
		for i := range t.NumField() {
			sf := t.Field(i)
			tag, tagged := sf.Tag.Lookup("db")
			if !tagged {
				tag, tagged = model.KnownTag(t, sf.Name)
			}
			if tag == "-" {
				continue
			}
			idx := append(slices.Clone(index), i)
			if sf.Anonymous && sf.Type.Kind() == reflect.Struct && !tagged {
				if err := walk(sf.Type, idx); err != nil {
					return err
				}
				continue
			}
			if !tagged && !model.Storable(sf.Type) {
				continue
			}
			l := leaf{key: fieldKey(sf.Name), name: sf.Name, index: idx, typ: sf.Type}
			if prev, dup := find(out, l.key); dup {
				return fmt.Errorf("porm: %s: fields %s and %s have the same name to Via", t, prev.name, l.name)
			}
			out = append(out, l)
		}
		return nil
	}
	return out, walk(t, nil)
}

func fieldKey(name string) string { return strings.ToLower(strings.ReplaceAll(name, "_", "")) }

func find(ls []leaf, key string) (leaf, bool) {
	for _, l := range ls {
		if l.key == key {
			return l, true
		}
	}
	return leaf{}, false
}

var errRecursive = errors.New("recursive types are not supported")

// convFor returns a function that sets a dst-typed value from a src-typed
// one, deep-copying, or an error if the types don't correspond.
func convFor(dt, st reflect.Type, seen map[[2]reflect.Type]bool) (convFunc, error) {
	if dt == st {
		return func(dst, src reflect.Value) { dst.Set(model.DeepCopy(src)) }, nil
	}
	pair := [2]reflect.Type{dt, st}
	if seen[pair] {
		return nil, errRecursive
	}
	seen[pair] = true
	defer delete(seen, pair)

	switch {
	case dt.Kind() == reflect.Pointer && st.Kind() == reflect.Pointer:
		elem, err := convFor(dt.Elem(), st.Elem(), seen)
		if err != nil {
			return nil, err
		}
		return func(dst, src reflect.Value) {
			if src.IsNil() {
				dst.SetZero()
				return
			}
			n := reflect.New(dt.Elem())
			elem(n.Elem(), src.Elem())
			dst.Set(n)
		}, nil
	case dt.Kind() == reflect.Slice && st.Kind() == reflect.Slice:
		elem, err := convFor(dt.Elem(), st.Elem(), seen)
		if err != nil {
			return nil, err
		}
		return func(dst, src reflect.Value) {
			if src.IsNil() {
				dst.SetZero()
				return
			}
			n := reflect.MakeSlice(dt, src.Len(), src.Len())
			for i := range src.Len() {
				elem(n.Index(i), src.Index(i))
			}
			dst.Set(n)
		}, nil
	case dt.Kind() == reflect.Array && st.Kind() == reflect.Array && dt.Len() == st.Len():
		elem, err := convFor(dt.Elem(), st.Elem(), seen)
		if err != nil {
			return nil, err
		}
		return func(dst, src reflect.Value) {
			for i := range src.Len() {
				elem(dst.Index(i), src.Index(i))
			}
		}, nil
	case dt.Kind() == reflect.Map && st.Kind() == reflect.Map:
		key, err := convFor(dt.Key(), st.Key(), seen)
		if err != nil {
			return nil, err
		}
		val, err := convFor(dt.Elem(), st.Elem(), seen)
		if err != nil {
			return nil, err
		}
		return func(dst, src reflect.Value) {
			if src.IsNil() {
				dst.SetZero()
				return
			}
			n := reflect.MakeMapWithSize(dt, src.Len())
			for it := src.MapRange(); it.Next(); {
				k, v := reflect.New(dt.Key()).Elem(), reflect.New(dt.Elem()).Elem()
				key(k, it.Key())
				val(v, it.Value())
				n.SetMapIndex(k, v)
			}
			dst.Set(n)
		}, nil
	case dt.Kind() == reflect.Struct && st.Kind() == reflect.Struct:
		copies, err := structCopies(dt, st, seen)
		if err != nil {
			return nil, err
		}
		return func(dst, src reflect.Value) {
			if !src.CanAddr() { // a map value, say: private fields need an address
				tmp := reflect.New(st).Elem()
				tmp.Set(src)
				src = tmp
			}
			copyFields(dst, src, copies)
		}, nil
	case sameKind(dt, st) && st.ConvertibleTo(dt):
		return func(dst, src reflect.Value) { dst.Set(src.Convert(dt)) }, nil
	}
	return nil, fmt.Errorf("no conversion from %s to %s", st, dt)
}

// structCopies matches every field of two different struct types.
func structCopies(dt, st reflect.Type, seen map[[2]reflect.Type]bool) ([]fieldCopy, error) {
	ds, err := flatten(dt)
	if err != nil {
		return nil, err
	}
	ss, err := flatten(st)
	if err != nil {
		return nil, err
	}
	var copies []fieldCopy
	for _, d := range ds {
		s, ok := find(ss, d.key)
		if !ok {
			return nil, fmt.Errorf("%s.%s has no field in %s", dt, d.name, st)
		}
		conv, err := convFor(d.typ, s.typ, seen)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", dt, d.name, err)
		}
		copies = append(copies, fieldCopy{dst: d.index, src: s.index, conv: conv})
	}
	for _, s := range ss {
		if _, ok := find(ds, s.key); !ok {
			return nil, fmt.Errorf("%s.%s has no field in %s", st, s.name, dt)
		}
	}
	return copies, nil
}

// sameKind allows conversions within strings, booleans, integers and
// floats, but not Go's int-to-string or number-to-number-of-another-kind
// surprises.
func sameKind(a, b reflect.Type) bool {
	group := func(k reflect.Kind) int {
		switch k {
		case reflect.String:
			return 1
		case reflect.Bool:
			return 2
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			return 3
		case reflect.Float32, reflect.Float64:
			return 4
		}
		return 0
	}
	ga := group(a.Kind())
	return ga != 0 && ga == group(b.Kind())
}
