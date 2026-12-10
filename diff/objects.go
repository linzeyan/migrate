package diff

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

type object struct {
	kind, name   string
	create, drop string
	table        string
}

func (o *object) key() string { return o.kind + " " + o.name }

func (e *engine) inspectObjects(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	switch e.family {
	case "postgres":
		return inspectPostgresObjects(ctx, conn, schema)
	case "mysql":
		return inspectMySQLObjects(ctx, conn, schema)
	case "sqlserver":
		return inspectSQLServerObjects(ctx, conn, schema)
	}
	return inspectSQLiteObjects(ctx, conn)
}

func inspectPostgresObjects(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	var db string
	if err := conn.QueryRowContext(ctx, `SELECT current_database()`).Scan(&db); err != nil {
		return nil, err
	}
	strip := schemaQualifier(`"`, db, schema)
	var out []*object
	err := scanRows(ctx, conn, `SELECT * FROM (
SELECT CASE c.relkind WHEN 'm' THEN 'materialized view' ELSE 'view' END AS kind, quote_ident(c.relname) AS name,
  CASE c.relkind WHEN 'm' THEN 'CREATE MATERIALIZED VIEW ' ELSE 'CREATE VIEW ' END || quote_ident(c.relname) || ' AS' || chr(10) ||
  rtrim(COALESCE((SELECT v.view_definition FROM information_schema.views v WHERE v.table_schema = n.nspname AND v.table_name = c.relname),
    pg_get_viewdef(c.oid)), ';') AS def,
  CASE c.relkind WHEN 'm' THEN 'DROP MATERIALIZED VIEW ' ELSE 'DROP VIEW ' END || quote_ident(c.relname) AS drop, '' AS tbl, c.oid::int8 AS ord
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind IN ('v', 'm')
UNION ALL
SELECT CASE p.prokind WHEN 'p' THEN 'procedure' ELSE 'function' END, quote_ident(p.proname) || '(' || pg_get_function_identity_arguments(p.oid) || ')',
  pg_get_functiondef(p.oid),
  CASE p.prokind WHEN 'p' THEN 'DROP PROCEDURE ' ELSE 'DROP FUNCTION ' END || quote_ident(p.proname) || '(' || pg_get_function_identity_arguments(p.oid) || ')',
  '', p.oid::int8
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
LEFT JOIN pg_depend d ON d.objid = p.oid AND d.deptype = 'e'
WHERE n.nspname = $1 AND d.objid IS NULL AND p.prokind IN ('f', 'p')
UNION ALL
SELECT 'trigger', quote_ident(t.tgname) || ' on ' || quote_ident(c.relname), pg_get_triggerdef(t.oid),
  'DROP TRIGGER ' || quote_ident(t.tgname) || ' ON ' || quote_ident(c.relname), c.relname, t.oid::int8
FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND NOT t.tgisinternal
) o ORDER BY ord`, []any{schema}, func(r *sql.Rows) error {
		o := &object{}
		var ord int64
		if err := r.Scan(&o.kind, &o.name, &o.create, &o.drop, &o.table, &ord); err != nil {
			return err
		}
		o.create = strip(strings.TrimSpace(o.create))
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect views, functions and triggers: %w", err)
	}
	return out, nil
}

func schemaQualifier(quote, db, schema string) func(string) string {
	name := func(s string) string {
		return `(?:` + regexp.QuoteMeta(quote+strings.ReplaceAll(s, quote, quote+quote)+quote) + `|\b` + regexp.QuoteMeta(s) + `)`
	}
	re := regexp.MustCompile(`(?:` + name(db) + `\.)?` + name(schema) + `\.`)
	return func(s string) string { return re.ReplaceAllString(s, "") }
}

var definer = regexp.MustCompile(` DEFINER=(?:` + "`[^`]*`" + `|'[^']*'|\S+)@(?:` + "`[^`]*`" + `|'[^']*'|\S+)`)

func inspectMySQLObjects(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	type found struct{ kind, name, table string }
	var list []found
	err := scanRows(ctx, conn, `SELECT 'view', TABLE_NAME, '' FROM information_schema.VIEWS WHERE TABLE_SCHEMA = ?
UNION ALL
SELECT LOWER(ROUTINE_TYPE), ROUTINE_NAME, '' FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?
UNION ALL
SELECT 'trigger', TRIGGER_NAME, EVENT_OBJECT_TABLE FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ?`,
		[]any{schema, schema, schema}, func(r *sql.Rows) error {
			var f found
			if err := r.Scan(&f.kind, &f.name, &f.table); err != nil {
				return err
			}
			list = append(list, f)
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("list views, routines and triggers: %w", err)
	}
	strip := schemaQualifier("`", schema, schema)
	var out []*object
	for _, f := range list {
		text, err := showCreate(ctx, conn, strings.ToUpper(f.kind)+" "+myQuote(f.name))
		if err != nil {
			return nil, fmt.Errorf("show create %s %s: %w", f.kind, f.name, err)
		}
		text = strip(definer.ReplaceAllString(text, ""))
		out = append(out, &object{kind: f.kind, name: f.name, create: text, drop: "DROP " + strings.ToUpper(f.kind) + " " + myQuote(f.name), table: f.table})
	}
	return out, nil
}

func showCreate(ctx context.Context, conn *sql.Conn, what string) (string, error) {
	rows, err := conn.QueryContext(ctx, "SHOW CREATE "+what)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	at := slices.IndexFunc(cols, func(c string) bool { return strings.HasPrefix(c, "Create ") || c == "SQL Original Statement" })
	if at < 0 {
		return "", fmt.Errorf("no CREATE statement among %q", cols)
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", err
		}
		return "", sql.ErrNoRows
	}
	if err := rows.Scan(ptrs...); err != nil {
		return "", err
	}
	if !vals[at].Valid {
		return "", fmt.Errorf("the definition is hidden; the dev database user needs to own it or have SHOW_ROUTINE")
	}
	return vals[at].String, rows.Close()
}

func inspectSQLServerObjects(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	var out []*object
	err := scanRows(ctx, conn, `SELECT CASE o.type WHEN 'V' THEN 'view' WHEN 'P' THEN 'procedure' WHEN 'TR' THEN 'trigger' ELSE 'function' END,
o.name, OBJECT_DEFINITION(o.object_id), COALESCE(OBJECT_NAME(o.parent_object_id), '')
FROM sys.objects o WHERE o.schema_id = SCHEMA_ID(@p1) AND o.type IN ('V', 'P', 'FN', 'IF', 'TF', 'TR') AND o.is_ms_shipped = 0
ORDER BY o.create_date, o.object_id`, []any{schema}, func(r *sql.Rows) error {
		o := &object{}
		var def sql.NullString
		if err := r.Scan(&o.kind, &o.name, &def, &o.table); err != nil {
			return err
		}
		if !def.Valid {
			return fmt.Errorf("the definition of %s %s is hidden (WITH ENCRYPTION or missing VIEW DEFINITION)", o.kind, o.name)
		}
		o.create = strings.TrimSpace(strings.TrimRight(strings.TrimSpace(def.String), ";"))
		o.drop = "DROP " + strings.ToUpper(o.kind) + " " + msQuote(o.name)
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect views, routines and triggers: %w", err)
	}
	return out, nil
}

func inspectSQLiteObjects(ctx context.Context, conn *sql.Conn) ([]*object, error) {
	var out []*object
	err := scanRows(ctx, conn, `SELECT type, name, sql, tbl_name FROM sqlite_master
WHERE type IN ('view', 'trigger') AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY rowid`, nil, func(r *sql.Rows) error {
		o := &object{}
		if err := r.Scan(&o.kind, &o.name, &o.create, &o.table); err != nil {
			return err
		}
		if o.kind == "view" {
			o.table = ""
		}
		o.drop = "DROP " + strings.ToUpper(o.kind) + " " + sqliteQuote(o.name)
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect views and triggers: %w", err)
	}
	return out, nil
}

func objectName(o *object) string {
	name, _, _ := strings.Cut(o.name, "(")
	if o.kind == "trigger" {
		name, _, _ = strings.Cut(name, " on ")
	}
	return strings.ToLower(unquote(name))
}

func mentions(o *object, names map[string]bool) bool {
	for _, tk := range tokenize(o.create) {
		if names[strings.ToLower(unquote(tk.text))] {
			return true
		}
	}
	return false
}

func planObjects(from, to []*object, changedTables map[string]bool) (drops, creates []string) {
	desired := map[string]*object{}
	for _, o := range to {
		desired[o.key()] = o
	}
	affected := map[string]bool{}
	for name := range changedTables {
		affected[strings.ToLower(name)] = true
	}
	redo, replace := map[string]bool{}, map[string]bool{}
	for grew := true; grew; {
		grew = false
		for _, o := range from {
			if redo[o.key()] || replace[o.key()] {
				continue
			}
			n := desired[o.key()]
			changed := n == nil || n.create != o.create
			if changed && n != nil && strings.HasPrefix(strings.ToUpper(n.create), "CREATE OR REPLACE ") {
				replace[o.key()] = true
				continue
			}
			routine := o.kind == "function" || o.kind == "procedure"
			if changed || o.table != "" && affected[strings.ToLower(o.table)] || !routine && mentions(o, affected) {
				redo[o.key()], grew = true, true
				if o.kind != "trigger" {
					affected[objectName(o)] = true
				}
			}
		}
	}
	ordered := orderObjects(from)
	for i := len(ordered) - 1; i >= 0; i-- {
		if redo[ordered[i].key()] {
			drops = append(drops, ordered[i].drop)
		}
	}
	current := map[string]bool{}
	for _, o := range from {
		current[o.key()] = true
	}
	for _, o := range orderObjects(to) {
		if !current[o.key()] || redo[o.key()] || replace[o.key()] {
			creates = append(creates, o.create)
		}
	}
	return drops, creates
}

func changedTables(from, to *schemaModel, sqlite bool) map[string]bool {
	out := map[string]bool{}
	for name, ft := range from.tables {
		tt := to.tables[name]
		if tt == nil || sqlite && sqliteTableChanged(ft, tt) {
			out[name] = true
			continue
		}
		for _, c := range ft.columns {
			if n := tt.column(c.name); n == nil || !n.same(c) {
				out[name] = true
			}
		}
	}
	return out
}

func orderObjects(list []*object) []*object {
	rank := func(o *object) int {
		switch o.kind {
		case "function", "procedure":
			return 0
		case "trigger":
			return 2
		}
		return 1
	}
	out := slices.Clone(list)
	slices.SortStableFunc(out, func(a, b *object) int { return rank(a) - rank(b) })
	placed := make([]*object, 0, len(out))
	done := map[string]bool{}
	for len(placed) < len(out) {
		progress := false
		for _, o := range out {
			if done[o.key()] {
				continue
			}
			deps := map[string]bool{}
			for _, other := range out {
				if other != o && !done[other.key()] && other.kind != "trigger" {
					deps[objectName(other)] = true
				}
			}
			delete(deps, objectName(o))
			if mentions(o, deps) {
				continue
			}
			placed, done[o.key()], progress = append(placed, o), true, true
		}
		if !progress {
			for _, o := range out {
				if !done[o.key()] {
					placed, done[o.key()] = append(placed, o), true
				}
			}
		}
	}
	return placed
}
