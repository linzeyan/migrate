package datasync

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Names chooses how source table and column names become target names.
type Names int

const (
	// NamesKeep uses every name exactly as the source spells it,
	// including its case. It is the default.
	NamesKeep Names = iota
	// NamesConvention rewrites names in the target engine's usual style:
	// snake_case for PostgreSQL, MySQL, MariaDB, SQLite, Elasticsearch and
	// OpenSearch (UserAccounts becomes user_accounts), PascalCase for SQL
	// Server (user_accounts becomes UserAccounts), camelCase for MongoDB
	// (user_accounts becomes userAccounts).
	NamesConvention
)

// ParseNames reads "keep" or "convention".
func ParseNames(s string) (Names, error) {
	switch s {
	case "", "keep":
		return NamesKeep, nil
	case "convention":
		return NamesConvention, nil
	}
	return 0, fmt.Errorf("unknown name style %q; use keep or convention", s)
}

func (t *table) out() string {
	if t.to != "" {
		return t.to
	}
	return t.name
}

func (c *column) out() string {
	if c.to != "" {
		return c.to
	}
	return c.name
}

func words(s string) []string {
	var out []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			out = append(out, string(cur))
			cur = cur[:0]
		}
	}
	rs := []rune(s)
	for i, r := range rs {
		switch {
		case unicode.IsMark(r):
		case !unicode.IsLetter(r) && !unicode.IsDigit(r):
			flush()
			continue
		case unicode.IsUpper(r) && len(cur) > 0:
			prev := cur[len(cur)-1]
			for k := len(cur) - 2; unicode.IsMark(prev) && k >= 0; k-- {
				prev = cur[k]
			}
			nextLower := i+1 < len(rs) && unicode.IsLower(rs[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || unicode.IsUpper(prev) && nextLower {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return out
}

func snakeCase(s string) string {
	w := words(s)
	if len(w) == 0 {
		return s
	}
	for i := range w {
		w[i] = strings.ToLower(w[i])
	}
	return strings.Join(w, "_")
}

func pascalCase(s string) string {
	w := words(s)
	if len(w) == 0 {
		return s
	}
	for i, x := range w {
		r, n := utf8.DecodeRuneInString(x)
		w[i] = string(unicode.ToUpper(r)) + strings.ToLower(x[n:])
	}
	return strings.Join(w, "")
}

func camelCase(s string) string {
	p := pascalCase(s)
	if p == "" {
		return p
	}
	r, n := utf8.DecodeRuneInString(p)
	return string(unicode.ToLower(r)) + p[n:]
}

// rename sets the target names: those in Options.Rename, keyed by source
// "table" or "table.column" (see ruleTables), else in Options.Names' style,
// and Options.Prefix before each table's. It also picks each table's
// target schema: the source's on a target with schemas, else a schema_
// prefix. A column Options.Add computes already
// has its target name.
func rename(opts Options, family string, tables []*table) {
	style, explicit := opts.Names, opts.Rename
	f := func(s string) string { return s }
	if style == NamesConvention {
		switch family {
		case "sqlserver":
			f = pascalCase
		case "mongodb":
			f = camelCase
		default:
			f = snakeCase
		}
	}
	for _, t := range tables {
		t.to = f(t.name)
		for _, c := range t.cols {
			if !c.added {
				c.to = f(c.name)
			}
		}
	}
	for _, k := range ruleKeys(tables, explicit) {
		named, cn, _ := ruleTables(tables, k)
		for _, t := range named {
			if cn == "" {
				t.to = explicit[k]
			} else if c := t.col(cn); c != nil && !c.added {
				c.to = explicit[k]
			}
		}
	}
	for _, t := range tables {
		switch family {
		case "postgres", "mysql", "sqlserver":
			t.dstSchema = t.schema
		default:
			if t.schema != "" {
				t.to = t.schema + "_" + t.to
			}
		}
		t.to = opts.Prefix + t.to
	}
}

// folding says how the target compares names: fold turns a table or column
// name into the form under which two names are the same object there.
type folding struct {
	tables, columns func(string) string
}

// target says e, a table inspected on the target, is where t is written.
func (f folding) target(e, t *table) bool {
	return f.tables(e.schema) == f.tables(t.dstSchema) && f.tables(e.name) == f.tables(t.out())
}

func exact(s string) string { return s }

func targetFolding(ctx context.Context, e *endpoint) (folding, error) {
	switch e.family {
	case "postgres":
		return folding{exact, exact}, nil
	case "mysql":
		var n int
		if err := e.conn.QueryRowContext(ctx, `SELECT @@lower_case_table_names`).Scan(&n); err != nil {
			return folding{}, err
		}
		if n == 0 {
			return folding{exact, strings.ToLower}, nil
		}
		return folding{strings.ToLower, strings.ToLower}, nil
	case "sqlserver":
		var coll string
		if err := e.conn.QueryRowContext(ctx, `SELECT CAST(DATABASEPROPERTYEX(DB_NAME(), 'Collation') AS nvarchar(128))`).Scan(&coll); err != nil {
			return folding{}, err
		}
		if strings.Contains(coll, "_CS") || strings.Contains(coll, "_BIN") {
			return folding{exact, exact}, nil
		}
		return folding{strings.ToLower, strings.ToLower}, nil
	}
	return folding{strings.ToLower, strings.ToLower}, nil
}

// nameLimit is the longest identifier the family keeps: PostgreSQL counts
// bytes and silently truncates longer names.
func nameLimit(family string) (int, func(string) int) {
	switch family {
	case "postgres":
		return 63, func(s string) int { return len(s) }
	case "mysql":
		return 64, utf8.RuneCountInString
	case "sqlserver":
		return 128, utf8.RuneCountInString
	}
	return 0, nil
}

// checkNames lists target names that would collide, or be cut short, on
// the target.
func checkNames(family string, fold folding, tables []*table) []string {
	var problems []string
	limit, length := nameLimit(family)
	tooLong := func(what, n string) {
		if limit > 0 && length(n) > limit {
			problems = append(problems, fmt.Sprintf("%s %q is longer than the %d %s allows", what, n, limit, family))
		}
	}
	seen := map[string]string{}
	for _, t := range tables {
		tooLong("table name", t.out())
		k := fold.tables(t.dstSchema) + "\x00" + fold.tables(t.out())
		if prev, ok := seen[k]; ok {
			problems = append(problems, fmt.Sprintf("tables %s and %s would be the same table %q on the target", prev, t.id(), t.out()))
		}
		seen[k] = t.id()
		cols := map[string]string{}
		for _, c := range t.cols {
			tooLong("column name", c.out())
			k := fold.columns(c.out())
			if prev, ok := cols[k]; ok {
				problems = append(problems, fmt.Sprintf("%s: columns %s and %s would be the same column %q on the target", t.id(), prev, c.name, c.out()))
			}
			cols[k] = c.name
		}
		for _, x := range t.targetAdd {
			tooLong("column name", x.name)
			if prev, ok := cols[fold.columns(x.name)]; ok {
				problems = append(problems, fmt.Sprintf("%s: --target-add %s would be the same column as %s on the target", t.id(), x.name, prev))
			}
			cols[fold.columns(x.name)] = x.name
		}
	}
	return problems
}
