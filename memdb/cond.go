package memdb

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/gokoda/core/errs"
	"github.com/gokoda/porm"
	"github.com/gokoda/porm/internal/model"
)

// predicate reports whether a row (a pointer to the model) matches.
type predicate func(row reflect.Value) (bool, error)

var (
	reCmp    = regexp.MustCompile(`^(\w+)\s*(=|!=|<>|<=|>=|<|>)\s*\?$`)
	reNull   = regexp.MustCompile(`(?i)^(\w+)\s+IS\s+(NOT\s+)?NULL$`)
	reAny    = regexp.MustCompile(`(?i)^(\w+)\s*=\s*ANY\s*\(\s*\?\s*\)$`)
	reAll    = regexp.MustCompile(`(?i)^(\w+)\s*(<>|!=)\s*ALL\s*\(\s*\?\s*\)$`)
	reLike   = regexp.MustCompile(`(?i)^(\w+)\s+(NOT\s+)?(LIKE|ILIKE)\s+\?$`)
	reAndSep = regexp.MustCompile(`(?i)\s+AND\s+`)
)

func unsupported(cond string) error {
	return errs.New(errs.KindUnknown, "memdb: unsupported condition %q; memdb understands "+
		"col op ?, IS [NOT] NULL, = ANY(?), <> ALL(?) and [NOT] [I]LIKE ?, joined by AND", cond)
}

// compileWhere turns porm conditions into one predicate.
func compileWhere(s *model.Schema, conds []porm.Cond) (predicate, error) {
	var preds []predicate
	for _, c := range conds {
		args := c.Args
		for _, term := range reAndSep.Split(strings.TrimSpace(c.SQL), -1) {
			term = strings.TrimSpace(term)
			for strings.HasPrefix(term, "(") && strings.HasSuffix(term, ")") && !strings.Contains(term[1:len(term)-1], "(") {
				term = strings.TrimSpace(term[1 : len(term)-1])
			}
			p, used, err := compileTerm(s, term, args)
			if err != nil {
				return nil, err
			}
			args = args[used:]
			preds = append(preds, p)
		}
		if len(args) != 0 {
			return nil, errs.New(errs.KindUnknown, "memdb: %q has more arguments than placeholders", c.SQL)
		}
	}
	return func(row reflect.Value) (bool, error) {
		for _, p := range preds {
			ok, err := p(row)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	}, nil
}

func compileTerm(s *model.Schema, term string, args []any) (predicate, int, error) {
	field := func(name string) (*model.Field, error) {
		f := s.Column(name)
		if f == nil {
			return nil, errs.New(errs.KindUnknown, "memdb: %s has no column %q", s.Table, name)
		}
		return f, nil
	}
	arg := func() (any, error) {
		if len(args) == 0 {
			return nil, errs.New(errs.KindUnknown, "memdb: %q has more placeholders than arguments", term)
		}
		return args[0], nil
	}
	value := func(row reflect.Value, f *model.Field) any { return s.Value(row, f).Interface() }

	switch {
	case reNull.MatchString(term):
		m := reNull.FindStringSubmatch(term)
		f, err := field(m[1])
		if err != nil {
			return nil, 0, err
		}
		not := m[2] != ""
		return func(row reflect.Value) (bool, error) { return isNull(value(row, f)) != not, nil }, 0, nil

	case reAny.MatchString(term), reAll.MatchString(term):
		var name string
		not := false // = ANY: in the list; <> ALL: not in the list
		if m := reAny.FindStringSubmatch(term); m != nil {
			name = m[1]
		} else {
			name, not = reAll.FindStringSubmatch(term)[1], true
		}
		f, err := field(name)
		if err != nil {
			return nil, 0, err
		}
		a, err := arg()
		if err != nil {
			return nil, 0, err
		}
		list := reflect.ValueOf(a)
		if list.Kind() != reflect.Slice && list.Kind() != reflect.Array {
			return nil, 0, errs.New(errs.KindUnknown, "memdb: %q needs a slice argument, got %T", term, a)
		}
		return func(row reflect.Value) (bool, error) {
			v := value(row, f)
			if isNull(v) {
				return false, nil
			}
			for i := range list.Len() {
				if compare(v, list.Index(i).Interface()) == 0 {
					return !not, nil
				}
			}
			return not, nil
		}, 1, nil

	case reLike.MatchString(term):
		m := reLike.FindStringSubmatch(term)
		f, err := field(m[1])
		if err != nil {
			return nil, 0, err
		}
		a, err := arg()
		if err != nil {
			return nil, 0, err
		}
		pat, ok := a.(string)
		if !ok {
			return nil, 0, errs.New(errs.KindUnknown, "memdb: %q needs a string pattern", term)
		}
		re, err := likeRegexp(pat, strings.EqualFold(m[3], "ILIKE"))
		if err != nil {
			return nil, 0, err
		}
		not := m[2] != ""
		return func(row reflect.Value) (bool, error) {
			v := value(row, f)
			if isNull(v) {
				return false, nil
			}
			return re.MatchString(toString(v)) != not, nil
		}, 1, nil

	case reCmp.MatchString(term):
		m := reCmp.FindStringSubmatch(term)
		f, err := field(m[1])
		if err != nil {
			return nil, 0, err
		}
		a, err := arg()
		if err != nil {
			return nil, 0, err
		}
		op := m[2]
		return func(row reflect.Value) (bool, error) {
			v := value(row, f)
			if isNull(v) || isNull(a) {
				return false, nil // SQL: comparisons with NULL are not true
			}
			c := compare(v, a)
			switch op {
			case "=":
				return c == 0, nil
			case "!=", "<>":
				return c != 0, nil
			case "<":
				return c < 0, nil
			case "<=":
				return c <= 0, nil
			case ">":
				return c > 0, nil
			default:
				return c >= 0, nil
			}
		}, 1, nil
	}
	return nil, 0, unsupported(term)
}

// likeRegexp translates a SQL LIKE pattern (% and _, backslash escapes).
func likeRegexp(pat string, fold bool) (*regexp.Regexp, error) {
	var b strings.Builder
	if fold {
		b.WriteString("(?is)")
	} else {
		b.WriteString("(?s)")
	}
	b.WriteString("^")
	for i := 0; i < len(pat); i++ {
		switch c := pat[i]; c {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		case '\\':
			if i+1 < len(pat) {
				i++
				b.WriteString(regexp.QuoteMeta(string(pat[i])))
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

// deref follows pointers; it returns nil for a nil pointer.
func deref(v any) any {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return nil
	}
	return rv.Interface()
}

func isNull(v any) bool { return deref(v) == nil }

// compare orders two values the way Postgres would for common column
// types: numbers by value whatever their Go type, strings by bytes (like
// COLLATE "C"), times chronologically, false before true. NULLs sort last,
// as in Postgres ascending order.
func compare(a, b any) int {
	a, b = deref(a), deref(b)
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	}
	if ta, ok := a.(time.Time); ok {
		if tb, ok := b.(time.Time); ok {
			return ta.Compare(tb)
		}
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if fa, ok := number(va); ok {
		if fb, ok := number(vb); ok {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			}
			return 0
		}
	}
	if va.Kind() == reflect.Bool && vb.Kind() == reflect.Bool {
		switch {
		case va.Bool() == vb.Bool():
			return 0
		case !va.Bool():
			return -1
		}
		return 1
	}
	return strings.Compare(toString(a), toString(b))
}

func number(v reflect.Value) (float64, bool) {
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return float64(v.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(v.Uint()), true
	case reflect.Float32, reflect.Float64:
		return v.Float(), true
	}
	return 0, false
}

func toString(v any) string {
	rv := reflect.ValueOf(deref(v))
	if rv.Kind() == reflect.String {
		return rv.String()
	}
	return fmt.Sprint(deref(v))
}
