package diff

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"
)

func sqliteQuote(s string) string { return pgQuote(s) }

func inspectSQLite(ctx context.Context, conn *sql.Conn) (*schemaModel, error) {
	s := &schemaModel{tables: map[string]*table{}}
	err := scanRows(ctx, conn, `SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\'`, nil, func(r *sql.Rows) error {
		var name, text string
		if err := r.Scan(&name, &text); err != nil {
			return err
		}
		t := s.table(name)
		t.sql = text
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect tables: %w", err)
	}
	for _, t := range s.tables {
		if err := inspectSQLiteTable(ctx, conn, t); err != nil {
			return nil, fmt.Errorf("inspect %s: %w", t.name, err)
		}
	}
	return s, nil
}

func inspectSQLiteTable(ctx context.Context, conn *sql.Conn, t *table) error {
	type pkCol struct {
		name string
		pos  int
	}
	var pk []pkCol
	err := scanRows(ctx, conn, `SELECT name, type, "notnull", COALESCE(dflt_value, ''), pk, hidden FROM pragma_table_xinfo(?) ORDER BY cid`, []any{t.name}, func(r *sql.Rows) error {
		c := &column{}
		var notNull bool
		var pos, hidden int
		if err := r.Scan(&c.name, &c.typ, &notNull, &c.def, &pos, &hidden); err != nil {
			return err
		}
		switch hidden {
		case 1:
			return nil
		case 2, 3:
			c.extra = "generated"
		}
		c.null = !notNull
		t.columns = append(t.columns, c)
		if pos > 0 {
			pk = append(pk, pkCol{c.name, pos})
		}
		return nil
	})
	if err != nil {
		return err
	}
	slices.SortFunc(pk, func(a, b pkCol) int { return a.pos - b.pos })
	for _, p := range pk {
		t.pk = append(t.pk, p.name)
	}
	type ixRow struct {
		name, origin string
		unique       bool
	}
	var ixs []ixRow
	err = scanRows(ctx, conn, `SELECT name, "unique", origin FROM pragma_index_list(?)`, []any{t.name}, func(r *sql.Rows) error {
		var x ixRow
		if err := r.Scan(&x.name, &x.unique, &x.origin); err != nil {
			return err
		}
		ixs = append(ixs, x)
		return nil
	})
	if err != nil {
		return err
	}
	for _, x := range ixs {
		switch x.origin {
		case "pk":
			continue
		case "u":
			var cols []string
			err := scanRows(ctx, conn, `SELECT COALESCE(name, ''), "desc" FROM pragma_index_xinfo(?) WHERE key = 1 ORDER BY seqno`, []any{x.name}, func(r *sql.Rows) error {
				var name string
				var desc bool
				if err := r.Scan(&name, &desc); err != nil {
					return err
				}
				if desc {
					name += " DESC"
				}
				cols = append(cols, name)
				return nil
			})
			if err != nil {
				return err
			}
			key := "UNIQUE (" + strings.Join(cols, ", ") + ")"
			t.indexes[key] = &index{name: key, unique: true, def: key, con: "auto"}
		default:
			var text string
			if err := conn.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?`, x.name).Scan(&text); err != nil {
				return err
			}
			t.indexes[x.name] = &index{name: x.name, unique: x.unique, def: normalize(text), sql: text}
		}
	}
	type fk struct {
		cols, refCols []string
		ref, upd, del string
	}
	fks := map[int]*fk{}
	err = scanRows(ctx, conn, `SELECT id, "table", "from", COALESCE("to", ''), on_update, on_delete FROM pragma_foreign_key_list(?) ORDER BY id, seq`, []any{t.name}, func(r *sql.Rows) error {
		var id int
		var ref, from, to, upd, del string
		if err := r.Scan(&id, &ref, &from, &to, &upd, &del); err != nil {
			return err
		}
		f := fks[id]
		if f == nil {
			f = &fk{ref: ref, upd: upd, del: del}
			fks[id] = f
		}
		f.cols, f.refCols = append(f.cols, from), append(f.refCols, to)
		return nil
	})
	if err != nil {
		return err
	}
	for _, f := range fks {
		key := "FOREIGN KEY (" + strings.Join(f.cols, ", ") + ") REFERENCES " + f.ref + " (" + strings.Join(f.refCols, ", ") +
			") ON UPDATE " + f.upd + " ON DELETE " + f.del
		t.fks[key] = key
	}
	toks := tokenize(t.sql)
	depth := 0
	for i, tk := range toks {
		switch tk.text {
		case "(":
			depth++
			continue
		case ")":
			depth--
			continue
		}
		if depth != 1 {
			continue
		}
		switch strings.ToUpper(tk.text) {
		case "AUTOINCREMENT":
			t.auto = true
		case "CHECK":
			if i+1 >= len(toks) || toks[i+1].text != "(" {
				continue
			}
			end := matching(toks, i+1)
			expr := joinTokens(toks[i+1 : end+1])
			key := expr
			if i >= 2 && strings.EqualFold(toks[i-2].text, "CONSTRAINT") {
				key = unquote(toks[i-1].text)
			}
			t.checks[key] = expr
		}
	}
	sqliteClauses(t, toks)
	return nil
}

func sqliteClauses(t *table, toks []token) {
	open := slices.IndexFunc(toks, func(tk token) bool { return tk.text == "(" })
	if open < 0 {
		return
	}
	end := matching(toks, open)
	var items [][]token
	start, depth := open+1, 0
	for i := open + 1; i <= end; i++ {
		switch toks[i].text {
		case "(":
			depth++
		case ")":
			if depth > 0 {
				depth--
				continue
			}
			fallthrough
		case ",":
			if depth == 0 {
				items = append(items, toks[start:i])
				start = i + 1
			}
		}
	}
	for _, item := range items {
		if len(item) == 0 {
			continue
		}
		var clauses []string
		depth := 0
		for i, tk := range item {
			switch tk.text {
			case "(":
				depth++
			case ")":
				depth--
			}
			if depth != 0 || i+1 >= len(item) {
				continue
			}
			switch strings.ToUpper(tk.text) {
			case "COLLATE":
				clauses = append(clauses, "COLLATE "+strings.ToUpper(unquote(item[i+1].text)))
			case "CONFLICT":
				clauses = append(clauses, "ON CONFLICT "+strings.ToUpper(item[i+1].text))
			}
		}
		if len(clauses) == 0 {
			continue
		}
		switch strings.ToUpper(item[0].text) {
		case "CONSTRAINT", "PRIMARY", "UNIQUE", "CHECK", "FOREIGN":
			key := strings.ToUpper(joinTokens(item))
			t.checks[key] = key
			continue
		}
		if c := t.column(unquote(item[0].text)); c != nil {
			c.extra = strings.TrimSpace(c.extra + " " + strings.Join(clauses, " "))
		}
	}
}

func sqliteTableChanged(from, to *table) bool {
	if from.auto != to.auto || !slices.Equal(from.pk, to.pk) || len(from.columns) != len(to.columns) ||
		!maps.Equal(from.checks, to.checks) || !maps.Equal(from.fks, to.fks) {
		return true
	}
	for i, c := range to.columns {
		if from.columns[i].name != c.name || !from.columns[i].same(c) {
			return true
		}
	}
	autos := func(t *table) []string {
		var out []string
		for k, ix := range t.indexes {
			if ix.con == "auto" {
				out = append(out, k)
			}
		}
		slices.Sort(out)
		return out
	}
	return !slices.Equal(autos(from), autos(to))
}

func planSQLite(from, to *schemaModel) (stmts []string, transactional bool) {
	var dropIdx, dropTables, creates, adds []string
	rebuilt := false
	for _, name := range sortedKeys(from.tables) {
		ft, tt := from.tables[name], to.tables[name]
		if tt == nil {
			dropTables = append(dropTables, "DROP TABLE "+sqliteQuote(name))
			continue
		}
		if sqliteTableChanged(ft, tt) {
			continue
		}
		for _, n := range sortedKeys(ft.indexes) {
			if ix := ft.indexes[n]; ix.con == "" {
				if o, ok := tt.indexes[n]; !ok || !o.same(ix) {
					dropIdx = append(dropIdx, "DROP INDEX "+sqliteQuote(n))
				}
			}
		}
	}
	for _, name := range sortedKeys(to.tables) {
		ft, tt := from.tables[name], to.tables[name]
		all := func() {
			for _, n := range sortedKeys(tt.indexes) {
				if ix := tt.indexes[n]; ix.con == "" {
					adds = append(adds, ix.sql)
				}
			}
		}
		switch {
		case ft == nil:
			creates = append(creates, tt.sql)
			all()
		case sqliteTableChanged(ft, tt):
			rebuilt = true
			tmp := "new_" + name
			var common []string
			for _, c := range tt.columns {
				if o := ft.column(c.name); o != nil && !strings.HasPrefix(o.extra, "generated") && !strings.HasPrefix(c.extra, "generated") {
					common = append(common, sqliteQuote(c.name))
				}
			}
			creates = append(creates, renameCreate(tt.sql, sqliteQuote(tmp)))
			if len(common) > 0 {
				cols := strings.Join(common, ", ")
				creates = append(creates, "INSERT INTO "+sqliteQuote(tmp)+" ("+cols+") SELECT "+cols+" FROM "+sqliteQuote(name))
			}
			creates = append(creates, "DROP TABLE "+sqliteQuote(name), "ALTER TABLE "+sqliteQuote(tmp)+" RENAME TO "+sqliteQuote(name))
			all()
		default:
			for _, n := range sortedKeys(tt.indexes) {
				if ix := tt.indexes[n]; ix.con == "" {
					if o, ok := ft.indexes[n]; !ok || !o.same(ix) {
						adds = append(adds, ix.sql)
					}
				}
			}
		}
	}
	stmts = slices.Concat(dropIdx, dropTables, creates, adds)
	if !rebuilt && len(dropTables) == 0 {
		return stmts, true
	}
	return slices.Concat([]string{"PRAGMA foreign_keys = off"}, stmts, []string{"PRAGMA foreign_keys = on"}), false
}

type token struct {
	text       string
	start, end int
}

func tokenize(s string) []token {
	var out []token
	for i := 0; i < len(s); {
		c := s[i]
		start := i
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
			continue
		case c == '-' && i+1 < len(s) && s[i+1] == '-':
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		case c == '/' && i+1 < len(s) && s[i+1] == '*':
			if j := strings.Index(s[i+2:], "*/"); j >= 0 {
				i += j + 4
			} else {
				i = len(s)
			}
			continue
		case c == '\'' || c == '"' || c == '`' || c == '[':
			closing := c
			if c == '[' {
				closing = ']'
			}
			i++
			for i < len(s) {
				if s[i] == closing {
					if closing != ']' && i+1 < len(s) && s[i+1] == closing {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case isWordByte(c):
			for i < len(s) && isWordByte(s[i]) {
				i++
			}
		default:
			i++
		}
		out = append(out, token{s[start:i], start, i})
	}
	return out
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
}

func matching(toks []token, open int) int {
	depth := 0
	for i := open; i < len(toks); i++ {
		switch toks[i].text {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return len(toks) - 1
}

func joinTokens(toks []token) string {
	parts := make([]string, len(toks))
	for i, t := range toks {
		parts[i] = t.text
	}
	return strings.Join(parts, " ")
}

func normalize(s string) string { return joinTokens(tokenize(s)) }

func unquote(s string) string {
	if len(s) >= 2 {
		switch s[0] {
		case '"', '`':
			return strings.ReplaceAll(s[1:len(s)-1], s[:1]+s[:1], s[:1])
		case '[':
			return s[1 : len(s)-1]
		}
	}
	return s
}

func renameCreate(text, name string) string {
	toks := tokenize(text)
	i := 0
	for i < len(toks) && toks[i].text != "(" {
		up := strings.ToUpper(toks[i].text)
		if up != "CREATE" && up != "TABLE" && up != "TEMP" && up != "TEMPORARY" && up != "IF" && up != "NOT" && up != "EXISTS" {
			break
		}
		i++
	}
	end := i
	for end+2 < len(toks) && toks[end+1].text == "." {
		end += 2
	}
	return text[:toks[i].start] + name + text[toks[end].end:]
}
