package diff

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

type myDDL struct{ tidb bool }

func myQuote(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

func myQuoteAll(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = myQuote(n)
	}
	return strings.Join(q, ", ")
}

var (
	niladicDefault = regexp.MustCompile(`(?i)^(current_timestamp|now|localtime|localtimestamp)(\(\d*\))?$`)
	callDefault    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*\(.*\)$`)
)

func inspectMySQL(ctx context.Context, conn *sql.Conn, schema string, tidb bool) (*schemaModel, error) {
	var version string
	if err := conn.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&version); err != nil {
		return nil, err
	}
	maria := strings.Contains(strings.ToLower(version), "mariadb")
	s := &schemaModel{tables: map[string]*table{}}
	collations := map[string]string{}
	err := scanRows(ctx, conn, `SELECT TABLE_NAME, COALESCE(TABLE_COLLATION, '') FROM information_schema.TABLES
WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'`, []any{schema}, func(r *sql.Rows) error {
		var name, coll string
		if err := r.Scan(&name, &coll); err != nil {
			return err
		}
		s.table(name)
		collations[name] = coll
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect tables: %w", err)
	}
	ambiguous := map[string][]ambiguousDefault{}
	err = scanRows(ctx, conn, `SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA,
COALESCE(COLLATION_NAME, ''), COALESCE(GENERATION_EXPRESSION, '')
FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? ORDER BY TABLE_NAME, ORDINAL_POSITION`, []any{schema}, func(r *sql.Rows) error {
		var tbl, nullable, extra, coll, gen string
		var def sql.NullString
		c := &column{}
		if err := r.Scan(&tbl, &c.name, &c.typ, &nullable, &def, &extra, &coll, &gen); err != nil {
			return err
		}
		t := s.tables[tbl]
		if t == nil {
			return nil
		}
		c.null = nullable == "YES"
		if coll != "" && coll != collations[tbl] {
			c.typ += " COLLATE " + coll
		}
		lower := strings.ToLower(extra)
		if gen != "" && strings.Contains(lower, "generated") && !strings.Contains(lower, "default_generated") {
			kind := "VIRTUAL"
			if strings.Contains(lower, "stored") || strings.Contains(lower, "persistent") {
				kind = "STORED"
			}
			c.typ += " GENERATED ALWAYS AS (" + gen + ") " + kind
		} else if def.Valid {
			c.def = myDefault(def.String, c.typ, lower, maria)
			if tidb && callDefault.MatchString(def.String) {
				ambiguous[tbl] = append(ambiguous[tbl], ambiguousDefault{c, def.String})
			}
		}
		var ext []string
		if strings.Contains(lower, "auto_increment") {
			ext = append(ext, "AUTO_INCREMENT")
		}
		if i := strings.Index(lower, "on update "); i >= 0 {
			ext = append(ext, "ON UPDATE "+extra[i+len("on update "):])
		}
		c.extra = strings.Join(ext, " ")
		t.columns = append(t.columns, c)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect columns: %w", err)
	}
	for _, tbl := range sortedKeys(ambiguous) {
		if err := tidbExpressionDefaults(ctx, conn, tbl, ambiguous[tbl]); err != nil {
			return nil, fmt.Errorf("inspect defaults of %s: %w", tbl, err)
		}
	}
	expr := "NULL"
	if !maria {
		expr = "EXPRESSION"
	}
	err = scanRows(ctx, conn, `SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COALESCE(INDEX_TYPE, ''),
COALESCE(COLUMN_NAME, ''), COALESCE(SUB_PART, 0), COALESCE(COLLATION, 'A'), COALESCE(`+expr+`, '')
FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX`, []any{schema}, func(r *sql.Rows) error {
		var tbl, name, typ, col, coll, ex string
		var nonUnique, sub int
		if err := r.Scan(&tbl, &name, &nonUnique, &typ, &col, &sub, &coll, &ex); err != nil {
			return err
		}
		t := s.tables[tbl]
		if t == nil {
			return nil
		}
		if name == "PRIMARY" {
			t.pkName, t.pk = name, append(t.pk, col)
			return nil
		}
		p := myQuote(col)
		if ex != "" {
			p = "(" + ex + ")"
		}
		if sub > 0 {
			p += fmt.Sprintf("(%d)", sub)
		}
		if coll == "D" {
			p += " DESC"
		}
		ix := t.indexes[name]
		if ix == nil {
			ix = &index{name: name, unique: nonUnique == 0}
			switch strings.ToUpper(typ) {
			case "FULLTEXT", "SPATIAL":
				ix.con = strings.ToUpper(typ)
			}
			t.indexes[name] = ix
			ix.def = "(" + p + ")"
		} else {
			ix.def = strings.TrimSuffix(ix.def, ")") + ", " + p + ")"
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect indexes: %w", err)
	}
	type fk struct {
		cols, refCols []string
		ref, del, upd string
	}
	fks := map[[2]string]*fk{}
	err = scanRows(ctx, conn, `SELECT k.TABLE_NAME, k.CONSTRAINT_NAME, k.COLUMN_NAME, k.REFERENCED_TABLE_NAME,
k.REFERENCED_COLUMN_NAME, r.DELETE_RULE, r.UPDATE_RULE
FROM information_schema.KEY_COLUMN_USAGE k JOIN information_schema.REFERENTIAL_CONSTRAINTS r
ON r.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND r.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND r.TABLE_NAME = k.TABLE_NAME
WHERE k.TABLE_SCHEMA = ? AND k.REFERENCED_TABLE_NAME IS NOT NULL
ORDER BY k.TABLE_NAME, k.CONSTRAINT_NAME, k.ORDINAL_POSITION`, []any{schema}, func(r *sql.Rows) error {
		var tbl, name, col, ref, refCol, del, upd string
		if err := r.Scan(&tbl, &name, &col, &ref, &refCol, &del, &upd); err != nil {
			return err
		}
		k := [2]string{tbl, name}
		f := fks[k]
		if f == nil {
			f = &fk{ref: ref, del: del, upd: upd}
			fks[k] = f
		}
		f.cols, f.refCols = append(f.cols, col), append(f.refCols, refCol)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect foreign keys: %w", err)
	}
	for k, f := range fks {
		if t := s.tables[k[0]]; t != nil {
			t.fks[k[1]] = "FOREIGN KEY (" + myQuoteAll(f.cols) + ") REFERENCES " + myQuote(f.ref) +
				" (" + myQuoteAll(f.refCols) + ") ON DELETE " + f.del + " ON UPDATE " + f.upd
		}
	}
	if tidb {
		return s, nil
	}
	level, sameTable := "'Table'", ""
	if maria {
		level, sameTable = "c.LEVEL", "AND t.TABLE_NAME = c.TABLE_NAME"
	}
	err = scanRows(ctx, conn, `SELECT t.TABLE_NAME, c.CONSTRAINT_NAME, c.CHECK_CLAUSE, `+level+`
FROM information_schema.CHECK_CONSTRAINTS c JOIN information_schema.TABLE_CONSTRAINTS t
ON t.CONSTRAINT_SCHEMA = c.CONSTRAINT_SCHEMA AND t.CONSTRAINT_NAME = c.CONSTRAINT_NAME AND t.CONSTRAINT_TYPE = 'CHECK'
`+sameTable+`
WHERE c.CONSTRAINT_SCHEMA = ?`, []any{schema}, func(r *sql.Rows) error {
		var tbl, name, clause, lvl string
		if err := r.Scan(&tbl, &name, &clause, &lvl); err != nil {
			return err
		}
		t := s.tables[tbl]
		if t == nil {
			return nil
		}
		check := "CHECK (" + clause + ")"
		if c := t.column(name); lvl == "Column" && c != nil {
			c.extra = strings.TrimSpace(c.extra + " " + check)
			return nil
		}
		t.checks[name] = check
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect checks: %w", err)
	}
	return s, nil
}

func myDefault(def, typ, extra string, maria bool) string {
	switch {
	case maria:
		if def == "NULL" {
			return ""
		}
		return def
	case niladicDefault.MatchString(def):
		return def
	case strings.Contains(extra, "default_generated"):
		return "(" + def + ")"
	case strings.HasPrefix(strings.ToLower(typ), "bit") && strings.HasPrefix(def, "b'"):
		return def
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(def) + "'"
}

func (myDDL) columnDef(c *column) string {
	s := myQuote(c.name) + " " + c.typ
	if c.null {
		s += " NULL"
	} else {
		s += " NOT NULL"
	}
	if c.def != "" {
		s += " DEFAULT " + c.def
	}
	if c.extra != "" {
		s += " " + c.extra
	}
	return s
}

func (d myDDL) createTable(t *table) string {
	lines := make([]string, 0, len(t.columns)+len(t.checks)+1)
	for _, c := range t.columns {
		lines = append(lines, d.columnDef(c))
	}
	if len(t.pk) > 0 {
		lines = append(lines, "PRIMARY KEY ("+myQuoteAll(t.pk)+")")
	}
	for _, ck := range sortedKeys(t.checks) {
		lines = append(lines, "CONSTRAINT "+myQuote(ck)+" "+t.checks[ck])
	}
	return "CREATE TABLE " + myQuote(t.name) + " (\n  " + strings.Join(lines, ",\n  ") + "\n)"
}

func (myDDL) dropTable(t string) string { return "DROP TABLE " + myQuote(t) }

func (d myDDL) addColumn(t string, c *column) string {
	return "ALTER TABLE " + myQuote(t) + " ADD COLUMN " + d.columnDef(c)
}

func (myDDL) dropColumn(t, c string) string {
	return "ALTER TABLE " + myQuote(t) + " DROP COLUMN " + myQuote(c)
}

func (d myDDL) alterColumn(t string, _, to *column) []string {
	return []string{"ALTER TABLE " + myQuote(t) + " MODIFY COLUMN " + d.columnDef(to)}
}

func (d myDDL) primaryKey(t string, from, to *table) (drop, add []string) {
	if d.tidb && len(from.pk) > 0 {
		return nil, d.rebuild(t, from, to)
	}
	if len(from.pk) > 0 {
		drop = []string{"ALTER TABLE " + myQuote(t) + " DROP PRIMARY KEY"}
	}
	if len(to.pk) > 0 {
		add = []string{"ALTER TABLE " + myQuote(t) + " ADD PRIMARY KEY (" + myQuoteAll(to.pk) + ")"}
	}
	return drop, add
}

func (myDDL) createIndex(t string, ix *index) string {
	kind := "INDEX "
	switch {
	case ix.con != "":
		kind = ix.con + " INDEX "
	case ix.unique:
		kind = "UNIQUE INDEX "
	}
	return "CREATE " + kind + myQuote(ix.name) + " ON " + myQuote(t) + " " + ix.def
}

func (myDDL) dropIndex(t string, ix *index) string {
	return "DROP INDEX " + myQuote(ix.name) + " ON " + myQuote(t)
}

func (myDDL) addConstraint(t, name, def string) string {
	return "ALTER TABLE " + myQuote(t) + " ADD CONSTRAINT " + myQuote(name) + " " + def
}

func (myDDL) dropForeignKey(t, name string) string {
	return "ALTER TABLE " + myQuote(t) + " DROP FOREIGN KEY " + myQuote(name)
}

func (myDDL) dropCheck(t, name string) string {
	return "ALTER TABLE " + myQuote(t) + " DROP CONSTRAINT " + myQuote(name)
}

func (d myDDL) rebuild(t string, from, to *table) []string {
	tmp := *to
	tmp.name, tmp.checks = t+"_rebuild", nil
	out := []string{d.createTable(&tmp)}
	for _, n := range sortedKeys(to.indexes) {
		if ix, ok := from.indexes[n]; ok && ix.same(to.indexes[n]) {
			out = append(out, d.createIndex(tmp.name, ix))
		}
	}
	var cols []string
	for _, c := range to.columns {
		if !strings.Contains(c.typ, " GENERATED ALWAYS AS ") {
			cols = append(cols, myQuote(c.name))
		}
	}
	list := strings.Join(cols, ", ")
	out = append(out,
		"INSERT INTO "+myQuote(tmp.name)+" ("+list+") SELECT "+list+" FROM "+myQuote(t),
		d.dropTable(t),
		"RENAME TABLE "+myQuote(tmp.name)+" TO "+myQuote(t))
	for _, fk := range sortedKeys(to.fks) {
		if from.fks[fk] == to.fks[fk] {
			out = append(out, d.addConstraint(t, fk, to.fks[fk]))
		}
	}
	return out
}

type ambiguousDefault struct {
	col *column
	raw string
}

func tidbExpressionDefaults(ctx context.Context, conn *sql.Conn, tbl string, cols []ambiguousDefault) error {
	var name, create string
	if err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+myQuote(tbl)).Scan(&name, &create); err != nil {
		return err
	}
	for _, line := range strings.Split(create, "\n") {
		line = strings.TrimSpace(line)
		for _, a := range cols {
			if strings.HasPrefix(line, myQuote(a.col.name)+" ") && strings.Contains(line, " DEFAULT "+a.raw) {
				a.col.def = "(" + a.raw + ")"
			}
		}
	}
	return nil
}
