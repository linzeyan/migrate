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

func tableRef(family, schema, name string) string {
	if schema == "" {
		return quoteIdent(family, name)
	}
	return quoteIdent(family, schema) + "." + quoteIdent(family, name)
}

// srcRef names t on its own connection: the source, or for a table read
// from the target, the target.
func srcRef(family string, t *table) string { return tableRef(family, t.schema, t.name) }

// dstRef names t's target table.
func dstRef(family string, t *table) string { return tableRef(family, t.dstSchema, t.out()) }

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
	b.WriteString(" FROM " + srcRef(family, t))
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
	b.WriteString("CREATE TABLE " + dstRef(family, t) + " (\n")
	for _, c := range t.cols {
		typ, err := columnType(family, src, c, keyBudget(family, t, c))
		if err != nil {
			return "", fmt.Errorf("%s.%s: %w", t.id(), c.name, err)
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
	for _, x := range t.targetAdd {
		if x.typ == "" {
			return "", fmt.Errorf("%s.%s: --target-add needs a type, in the target's SQL, for sync to create %s", t.id(), x.name, t.out())
		}
		b.WriteString("  " + quoteIdent(family, x.name) + " " + x.typ + ",\n")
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

	cond := t.targetWhere
	switch family {
	case "sqlserver":
		b.WriteString("(VALUES ")
		values(true)
		b.WriteString(")")
		return msMerge(t, b.String())
	case "mysql":
		b.WriteString("INSERT INTO " + dstRef(family, t) + " (" + strings.Join(cols, ", ") + ") VALUES ")
		values(false)
		for _, c := range t.cols {
			if !t.isKey(c) && cond == "" {
				sets = append(sets, q(c.out())+" = VALUES("+q(c.out())+")")
			}
		}
		if len(sets) == 0 {
			sets = append(sets, keys[0]+" = "+keys[0])
		}
		b.WriteString(" ON DUPLICATE KEY UPDATE " + strings.Join(sets, ", "))
		return b.String()
	}
	b.WriteString("INSERT INTO " + dstRef(family, t) + " (" + strings.Join(cols, ", ") + ") VALUES ")
	values(false)
	return onConflict(family, t, keys, &b)
}

// onConflict ends the INSERT in b, keys being t's quoted key columns, with
// what PostgreSQL and SQLite do with a row the target has already.
func onConflict(family string, t *table, keys []string, b *strings.Builder) string {
	q := func(s string) string { return quoteIdent(family, s) }
	cond := t.targetWhere
	var sets []string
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
		if cond != "" {
			// The target's row and excluded have the same columns, so the
			// condition runs in a subquery where its names mean only the
			// target's row.
			var match []string
			for _, k := range keys {
				match = append(match, "migrate_d."+k+" = "+dstRef(family, t)+"."+k)
			}
			b.WriteString(" WHERE EXISTS (SELECT 1 FROM " + dstRef(family, t) + " AS migrate_d WHERE " + strings.Join(match, " AND ") + " AND (" + cond + "))")
		}
	}
	return b.String()
}

// pgStageSQL is upsertSQL over the staging table stage, whose text columns
// v1, v2, … are cast to the target's column types.
func pgStageSQL(t *table, types []string, stage string) string {
	q := func(s string) string { return quoteIdent("postgres", s) }
	cols := make([]string, len(t.cols))
	src := make([]string, len(t.cols))
	var keys []string
	for i, c := range t.cols {
		cols[i] = q(c.out())
		src[i] = fmt.Sprintf("CAST(v%d AS %s)", i+1, types[i])
		if t.isKey(c) {
			keys = append(keys, q(c.out()))
		}
	}
	var b strings.Builder
	b.WriteString("INSERT INTO " + dstRef("postgres", t) + " (" + strings.Join(cols, ", ") + ") SELECT " + strings.Join(src, ", ") + " FROM " + stage)
	return onConflict("postgres", t, keys, &b)
}

// mysqlCondUpdate is, on MySQL with Options.TargetWhere, the statement run
// before upsertSQL, which then only inserts the rows the target lacks: it
// overwrites the target's rows that match the condition, with the same
// arguments. ON DUPLICATE KEY UPDATE cannot test the old row once before
// changing it.
func mysqlCondUpdate(t *table, rows int) string {
	q := func(s string) string { return quoteIdent("mysql", s) }
	var b strings.Builder
	b.WriteString("UPDATE " + dstRef("mysql", t) + " JOIN (")
	for r := range rows {
		if r > 0 {
			b.WriteString(" UNION ALL ")
		}
		b.WriteString("SELECT ")
		for i := range t.cols {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("?")
			if r == 0 {
				fmt.Fprintf(&b, " AS v%d", i+1)
			}
		}
	}
	b.WriteString(") AS migrate_s ON ")
	var on, sets []string
	for i, c := range t.cols {
		v := fmt.Sprintf("migrate_s.v%d", i+1)
		if t.isKey(c) {
			on = append(on, dstRef("mysql", t)+"."+q(c.out())+" = "+v)
		} else {
			sets = append(sets, dstRef("mysql", t)+"."+q(c.out())+" = "+v)
		}
	}
	if len(sets) == 0 {
		sets = append(sets, on[0])
	}
	b.WriteString(strings.Join(on, " AND ") + " SET " + strings.Join(sets, ", ") + " WHERE (" + t.targetWhere + ")")
	return b.String()
}

// msMerge is the MERGE that upserts the rows of source, a derived table
// with a column for each of t's columns. They are named v1, v2, … so that
// a condition's bare column names can only mean the target's columns.
func msMerge(t *table, source string) string {
	q := func(s string) string { return quoteIdent("sqlserver", s) }
	alias := func(i int) string { return fmt.Sprintf("s.[v%d]", i+1) }
	as := make([]string, len(t.cols))
	cols := make([]string, len(t.cols))
	src := make([]string, len(t.cols))
	var on, sets []string
	for i, c := range t.cols {
		as[i], cols[i], src[i] = fmt.Sprintf("[v%d]", i+1), q(c.out()), alias(i)
		if t.isKey(c) {
			on = append(on, "d."+q(c.out())+" = "+alias(i))
		} else {
			sets = append(sets, "d."+q(c.out())+" = "+alias(i))
		}
	}
	var b strings.Builder
	b.WriteString("MERGE INTO " + dstRef("sqlserver", t) + " AS d USING " + source + " AS s (" + strings.Join(as, ", ") + ") ON " + strings.Join(on, " AND "))
	if len(sets) > 0 {
		b.WriteString(" WHEN MATCHED")
		if t.targetWhere != "" {
			b.WriteString(" AND (" + t.targetWhere + ")")
		}
		b.WriteString(" THEN UPDATE SET " + strings.Join(sets, ", "))
	}
	b.WriteString(" WHEN NOT MATCHED THEN INSERT (" + strings.Join(cols, ", ") + ") VALUES (" + strings.Join(src, ", ") + ");")
	return b.String()
}

// msMergeSQL is msMerge over the staging table stage, its values cast to
// the target's column types and, for text, given the target column's
// collation: a staging column's collation would conflict with it.
func msMergeSQL(t *table, types, collations []string, stage string) string {
	sel := make([]string, len(t.cols))
	for i := range t.cols {
		sel[i] = fmt.Sprintf("CAST([v%d] AS %s)", i+1, types[i])
		if collations[i] != "" {
			sel[i] += " COLLATE " + collations[i]
		}
	}
	return msMerge(t, "(SELECT "+strings.Join(sel, ", ")+" FROM "+stage+")")
}
