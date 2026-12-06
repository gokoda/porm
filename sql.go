package porm

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/gokoda/porm/internal/model"
)

// ident quotes a possibly schema-qualified name: payroll.pay_runs →
// "payroll"."pay_runs".
func ident(name string) string {
	return pgx.Identifier(strings.Split(name, ".")).Sanitize()
}

// bind rewrites ? placeholders to $n, numbering from *n+1, and appends the
// arguments. Question marks inside single- or double-quoted strings are
// left alone. The number of placeholders must match len(args).
func bind(sql string, args []any, n *int, out *[]any) (string, error) {
	var b strings.Builder
	used := 0
	var quote byte
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '?':
			if used == len(args) {
				return "", fmt.Errorf("porm: %q has more ? placeholders than arguments (%d)", sql, len(args))
			}
			*n++
			b.WriteString("$" + strconv.Itoa(*n))
			*out = append(*out, args[used])
			used++
			continue
		}
		b.WriteByte(c)
	}
	if used != len(args) {
		return "", fmt.Errorf("porm: %q has %d ? placeholders but %d arguments", sql, used, len(args))
	}
	return b.String(), nil
}

// selectSQL builds a SELECT (or SELECT count(*) when count is true) for sp.
func selectSQL(s *model.Schema, sp Spec, count bool) (string, []any, error) {
	var b strings.Builder
	var args []any
	n := 0
	if count {
		b.WriteString("SELECT count(*) FROM ")
	} else {
		b.WriteString("SELECT ")
		b.WriteString(columnList(s))
		b.WriteString(" FROM ")
	}
	b.WriteString(ident(s.Table))

	var conds []string
	for _, c := range sp.Where {
		sql, err := bind(c.SQL, c.Args, &n, &args)
		if err != nil {
			return "", nil, err
		}
		conds = append(conds, "("+sql+")")
	}
	if sd := s.SoftDelete; sd != nil && !sp.WithDeleted {
		conds = append(conds, ident(sd.Column)+" IS NULL")
	}
	if sp.After != nil {
		conds = append(conds, keyset(sp.Order, sp.After, &n, &args))
	}
	if len(conds) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(conds, " AND "))
	}
	if !count && len(sp.Order) > 0 {
		b.WriteString(" ORDER BY ")
		for i, o := range sp.Order {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(ident(o.Field.Column))
			if o.Desc {
				b.WriteString(" DESC")
			}
		}
	}
	if !count && sp.Limit > 0 {
		b.WriteString(" LIMIT " + strconv.Itoa(sp.Limit))
	}
	return b.String(), args, nil
}

// keyset builds the condition for rows after the cursor values:
// (a > $1) OR (a = $1 AND b < $2) OR … with > for ASC and < for DESC terms.
func keyset(order []model.OrderBy, after []any, n *int, args *[]any) string {
	ph := make([]string, len(after))
	for i, v := range after {
		*n++
		ph[i] = "$" + strconv.Itoa(*n)
		*args = append(*args, v)
	}
	ors := make([]string, len(order))
	for i, o := range order {
		var and []string
		for j := range i {
			and = append(and, ident(order[j].Field.Column)+" = "+ph[j])
		}
		op := " > "
		if o.Desc {
			op = " < "
		}
		and = append(and, ident(o.Field.Column)+op+ph[i])
		ors[i] = "(" + strings.Join(and, " AND ") + ")"
	}
	return "(" + strings.Join(ors, " OR ") + ")"
}

func columnList(s *model.Schema) string {
	cols := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		cols[i] = ident(f.Column)
	}
	return strings.Join(cols, ", ")
}

func placeholders(from, count int) string {
	ps := make([]string, count)
	for i := range ps {
		ps[i] = "$" + strconv.Itoa(from+i)
	}
	return strings.Join(ps, ", ")
}
