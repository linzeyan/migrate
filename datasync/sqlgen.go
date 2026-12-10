package datasync

import (
	"fmt"
	"strings"
)

func quoteIdent(family, name string) string {
	switch family {
	case "mysql":
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	case "sqlserver":
		return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func placeholder(family string, n int) string {
	switch family {
	case "postgres":
		return fmt.Sprintf("$%d", n)
	case "sqlserver":
		return fmt.Sprintf("@p%d", n)
	}
	return "?"
}

// maxParams is how many bind parameters one statement may carry.
func maxParams(family string) int {
	switch family {
	case "sqlserver":
		return 2000
	case "sqlite":
		return 32000
	}
	return 65000
}

func selectList(family string, t *table) string {
	parts := make([]string, len(t.cols))
	for i, c := range t.cols {
		parts[i] = c.expr
		if parts[i] == "" {
			parts[i] = quoteIdent(family, c.name)
		}
	}
	return strings.Join(parts, ", ")
}

// pageQuery reads the next limit rows of t in primary-key order, after the
// key values passed as arguments (none for the first page). The arguments
// are the key values repeated as keyArgs lays them out.
func pageQuery(family string, t *table, first bool, limit int) string {
	var b strings.Builder
	b.WriteString("SELECT ")
	if family == "sqlserver" {
		fmt.Fprintf(&b, "TOP (%d) ", limit)
	}
	b.WriteString(selectList(family, t))
	b.WriteString(" FROM " + quoteIdent(family, t.name))
	if t.where != "" {
		b.WriteString(" WHERE (" + t.where + ")")
		if !first {
			b.WriteString(" AND (")
		}
	} else if !first {
		b.WriteString(" WHERE (")
	}
	if !first {
		n := 0
		for i := range t.key {
			if i > 0 {
				b.WriteString(" OR ")
			}
			b.WriteString("(")
			for j := 0; j <= i; j++ {
				if j > 0 {
					b.WriteString(" AND ")
				}
				n++
				op := " = "
				if j == i {
					op = " > "
				}
				b.WriteString(quoteIdent(family, t.key[j].name) + op + placeholder(family, n))
			}
			b.WriteString(")")
		}
		b.WriteString(")")
	}
	b.WriteString(" ORDER BY ")
	for i, k := range t.key {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(family, k.name))
	}
	if family != "sqlserver" {
		fmt.Fprintf(&b, " LIMIT %d", limit)
	}
	return b.String()
}

func keyArgs(key []any) []any {
	var out []any
	for i := range key {
		out = append(out, key[:i+1]...)
	}
	return out
}

// keyMatch matches n primary keys, given as arguments key after key:
// (k1 = ? AND k2 = ?) OR …. casts, when set, types each parameter.
func keyMatch(family string, names []string, n int, casts []string) string {
	var b strings.Builder
	p := 0
	for r := range n {
		if r > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(")
		for i, name := range names {
			if i > 0 {
				b.WriteString(" AND ")
			}
			p++
			arg := placeholder(family, p)
			if casts != nil {
				arg = "CAST(" + arg + " AS " + casts[i] + ")"
			}
			b.WriteString(quoteIdent(family, name) + " = " + arg)
		}
		b.WriteString(")")
	}
	return b.String()
}

// createTable is the CREATE TABLE sync runs on the target for t, read from
// an engine of family src.
func createTable(family, src string, t *table) (string, error) {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + quoteIdent(family, t.out()) + " (\n")
	for _, c := range t.cols {
		typ, err := columnType(family, src, c, keyBudget(family, t, c))
		if err != nil {
			return "", fmt.Errorf("%s.%s: %w", t.name, c.name, err)
		}
		b.WriteString("  " + quoteIdent(family, c.out()) + " " + typ)
		if family == "sqlserver" && src == "sqlserver" && c.collation != "" && c.dst == nil {
			b.WriteString(" COLLATE " + c.collation)
		}
		if t.isKey(c) && family != src {
			switch {
			case family == "mysql" && (c.kind == kindString || c.kind == kindJSON):
				b.WriteString(" COLLATE utf8mb4_bin")
			case family == "sqlserver" && (c.kind == kindString || c.kind == kindJSON):
				b.WriteString(" COLLATE Latin1_General_100_BIN2")
			}
		}
		if !c.nullable || t.isKey(c) {
			b.WriteString(" NOT NULL")
		}
		b.WriteString(",\n")
	}
	b.WriteString("  PRIMARY KEY (")
	for i, k := range t.key {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteIdent(family, k.out()))
	}
	b.WriteString(")\n)")
	if family == "mysql" {
		b.WriteString(" DEFAULT CHARSET=utf8mb4")
	}
	return b.String(), nil
}

// upsertSQL inserts rows rows into t, replacing rows whose primary key
// already exists. types are the target's column types, used by SQL Server
// to type the parameters.
func upsertSQL(family string, t *table, rows int, types []string) string {
	q := func(s string) string { return quoteIdent(family, s) }
	cols := make([]string, len(t.cols))
	for i, c := range t.cols {
		cols[i] = q(c.out())
	}
	var b strings.Builder
	n := 0
	values := func(cast bool) {
		for r := range rows {
			if r > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(")
			for i := range t.cols {
				if i > 0 {
					b.WriteString(", ")
				}
				n++
				if cast {
					fmt.Fprintf(&b, "CAST(%s AS %s)", placeholder(family, n), types[i])
				} else {
					b.WriteString(placeholder(family, n))
				}
			}
			b.WriteString(")")
		}
	}
	var keys, sets []string
	for _, c := range t.cols {
		if t.isKey(c) {
			keys = append(keys, q(c.out()))
		}
	}

	switch family {
	case "sqlserver":
		b.WriteString("MERGE INTO " + q(t.out()) + " AS d USING (VALUES ")
		values(true)
		b.WriteString(") AS s (" + strings.Join(cols, ", ") + ") ON ")
		for i, k := range keys {
			if i > 0 {
				b.WriteString(" AND ")
			}
			b.WriteString("d." + k + " = s." + k)
		}
		for _, c := range t.cols {
			if !t.isKey(c) {
				sets = append(sets, "d."+q(c.out())+" = s."+q(c.out()))
			}
		}
		if len(sets) > 0 {
			b.WriteString(" WHEN MATCHED THEN UPDATE SET " + strings.Join(sets, ", "))
		}
		src := make([]string, len(cols))
		for i, c := range cols {
			src[i] = "s." + c
		}
		b.WriteString(" WHEN NOT MATCHED THEN INSERT (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(src, ", ") + ");")
		return b.String()
	case "mysql":
		b.WriteString("INSERT INTO " + q(t.out()) + " (" + strings.Join(cols, ", ") + ") VALUES ")
		values(false)
		for _, c := range t.cols {
			if !t.isKey(c) {
				sets = append(sets, q(c.out())+" = VALUES("+q(c.out())+")")
			}
		}
		if len(sets) == 0 {
			sets = append(sets, keys[0]+" = "+keys[0])
		}
		b.WriteString(" ON DUPLICATE KEY UPDATE " + strings.Join(sets, ", "))
		return b.String()
	}
	b.WriteString("INSERT INTO " + q(t.out()) + " (" + strings.Join(cols, ", ") + ") VALUES ")
	values(false)
	b.WriteString(" ON CONFLICT (" + strings.Join(keys, ", ") + ") DO ")
	for _, c := range t.cols {
		if !t.isKey(c) {
			sets = append(sets, q(c.out())+" = excluded."+q(c.out()))
		}
	}
	if len(sets) == 0 {
		b.WriteString("NOTHING")
	} else {
		b.WriteString("UPDATE SET " + strings.Join(sets, ", "))
	}
	return b.String()
}
