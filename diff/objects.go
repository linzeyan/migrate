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
	alter, fixed string
	retire       []string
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

func (e *engine) inspectTypes(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	switch e.family {
	case "postgres":
		return inspectPostgresTypes(ctx, conn, schema)
	case "sqlserver":
		return inspectSQLServerSequences(ctx, conn, schema)
	}
	return nil, nil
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
LEFT JOIN pg_depend d ON d.objid = p.oid AND d.deptype IN ('e', 'i')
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

func inspectPostgresTypes(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	var db string
	if err := conn.QueryRowContext(ctx, `SELECT current_database()`).Scan(&db); err != nil {
		return nil, err
	}
	strip := schemaQualifier(`"`, db, schema)
	var out []*object
	err := scanRows(ctx, conn, `SELECT * FROM (
SELECT 'domain' AS kind, quote_ident(t.typname) AS name,
  'CREATE DOMAIN ' || quote_ident(t.typname) || ' AS ' || format_type(t.typbasetype, t.typtypmod) ||
  COALESCE((SELECT ' COLLATE ' || quote_ident(co.collname) FROM pg_collation co JOIN pg_type b ON b.oid = t.typbasetype
    WHERE co.oid = t.typcollation AND t.typcollation <> b.typcollation), '') ||
  COALESCE(' DEFAULT ' || t.typdefault, '') || CASE WHEN t.typnotnull THEN ' NOT NULL' ELSE '' END ||
  COALESCE((SELECT string_agg(' CONSTRAINT ' || quote_ident(k.conname) || ' ' || pg_get_constraintdef(k.oid), '' ORDER BY k.conname)
    FROM pg_constraint k WHERE k.contypid = t.oid AND k.contype = 'c'), '') AS def,
  'DROP DOMAIN ' || quote_ident(t.typname) AS drop, '' AS retire, t.oid::int8 AS ord
FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
WHERE n.nspname = $1 AND t.typtype = 'd'
UNION ALL
SELECT 'type', quote_ident(t.typname),
  'CREATE TYPE ' || quote_ident(t.typname) || ' AS (' || COALESCE((SELECT string_agg(quote_ident(a.attname) || ' ' ||
    format_type(a.atttypid, a.atttypmod) || COALESCE((SELECT ' COLLATE ' || quote_ident(co.collname) FROM pg_collation co
      JOIN pg_type ty ON ty.oid = a.atttypid WHERE co.oid = a.attcollation AND a.attcollation <> ty.typcollation), ''), ', ' ORDER BY a.attnum)
    FROM pg_attribute a WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped), '') || ')',
  'DROP TYPE ' || quote_ident(t.typname), '', t.oid::int8
FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace JOIN pg_class c ON c.oid = t.typrelid
WHERE n.nspname = $1 AND t.typtype = 'c' AND c.relkind = 'c'
UNION ALL
SELECT 'type', quote_ident(t.typname),
  'CREATE TYPE ' || quote_ident(t.typname) || ' AS RANGE (SUBTYPE = ' || format_type(r.rngsubtype, NULL) ||
  CASE WHEN oc.opcdefault THEN '' ELSE ', SUBTYPE_OPCLASS = ' || quote_ident(oc.opcname) END ||
  COALESCE((SELECT ', COLLATION = ' || quote_ident(co.collname) FROM pg_collation co JOIN pg_type st ON st.oid = r.rngsubtype
    WHERE co.oid = r.rngcollation AND r.rngcollation <> st.typcollation), '') ||
  CASE WHEN r.rngcanonical::oid = 0 THEN '' ELSE ', CANONICAL = ' || r.rngcanonical::regproc::text END ||
  CASE WHEN r.rngsubdiff::oid = 0 THEN '' ELSE ', SUBTYPE_DIFF = ' || r.rngsubdiff::regproc::text END || ')',
  'DROP TYPE ' || quote_ident(t.typname),
  COALESCE((SELECT string_agg('ALTER FUNCTION ' || p.oid::regprocedure::text || ' RENAME TO ' || quote_ident(p.proname || '_retired'), chr(10) ORDER BY p.oid)
    FROM pg_proc p JOIN pg_depend d ON d.objid = p.oid AND d.classid = 'pg_proc'::regclass AND d.deptype = 'i'
    WHERE d.refobjid IN (t.oid, r.rngmultitypid)) || chr(10), '') ||
  'ALTER TYPE ' || quote_ident(m.typname) || ' RENAME TO ' || quote_ident(m.typname || '_retired'), t.oid::int8
FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace JOIN pg_range r ON r.rngtypid = t.oid
JOIN pg_opclass oc ON oc.oid = r.rngsubopc JOIN pg_type m ON m.oid = r.rngmultitypid
WHERE n.nspname = $1 AND t.typtype = 'r'
) o ORDER BY ord`, []any{schema}, func(r *sql.Rows) error {
		o := &object{}
		var retire string
		var ord int64
		if err := r.Scan(&o.kind, &o.name, &o.create, &o.drop, &retire, &ord); err != nil {
			return err
		}
		o.create = strip(o.create)
		if retire != "" {
			o.retire = strings.Split(strip(retire), "\n")
		}
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect domains and types: %w", err)
	}
	err = scanRows(ctx, conn, `SELECT quote_ident(s.sequence_name), s.data_type, s.start_value, s.minimum_value, s.maximum_value,
s.increment, s.cycle_option
FROM information_schema.sequences s JOIN pg_namespace n ON n.nspname = s.sequence_schema
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = s.sequence_name
WHERE s.sequence_schema = $1
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype IN ('a', 'i'))
ORDER BY c.oid`, []any{schema}, func(r *sql.Rows) error {
		var name, typ, start, minimum, maximum, step, cycle string
		if err := r.Scan(&name, &typ, &start, &minimum, &maximum, &step, &cycle); err != nil {
			return err
		}
		spec := "AS " + typ + " INCREMENT BY " + step + " MINVALUE " + minimum + " MAXVALUE " + maximum + " START WITH " + start
		if cycle == "YES" {
			spec += " CYCLE"
		} else {
			spec += " NO CYCLE"
		}
		out = append(out, &object{kind: "sequence", name: name, create: "CREATE SEQUENCE " + name + " " + spec,
			alter: "ALTER SEQUENCE " + name + " " + spec, drop: "DROP SEQUENCE " + name})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect sequences: %w", err)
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
	type found struct{ kind, name, table, starts string }
	var list []found
	err := scanRows(ctx, conn, `SELECT 'view', TABLE_NAME, '', '' FROM information_schema.VIEWS WHERE TABLE_SCHEMA = ?
UNION ALL
SELECT LOWER(ROUTINE_TYPE), ROUTINE_NAME, '', '' FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?
UNION ALL
SELECT 'trigger', TRIGGER_NAME, EVENT_OBJECT_TABLE, '' FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ?
UNION ALL
SELECT 'event', EVENT_NAME, '', CASE WHEN CONVERT_TZ(STARTS, TIME_ZONE, @@session.time_zone) = CREATED
  THEN DATE_FORMAT(STARTS, '%Y-%m-%d %H:%i:%s') ELSE '' END
FROM information_schema.EVENTS WHERE EVENT_SCHEMA = ?`,
		[]any{schema, schema, schema, schema}, func(r *sql.Rows) error {
			var f found
			var starts sql.NullString
			if err := r.Scan(&f.kind, &f.name, &f.table, &starts); err != nil {
				return err
			}
			f.starts = starts.String
			list = append(list, f)
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("list views, routines, triggers and events: %w", err)
	}
	strip := schemaQualifier("`", schema, schema)
	var out []*object
	for _, f := range list {
		text, err := showCreate(ctx, conn, strings.ToUpper(f.kind)+" "+myQuote(f.name))
		if err != nil {
			return nil, fmt.Errorf("show create %s %s: %w", f.kind, f.name, err)
		}
		text = strip(definer.ReplaceAllString(text, ""))
		if f.starts != "" {
			text = strings.Replace(text, " STARTS '"+f.starts+"'", "", 1)
		}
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
	var db string
	if err := conn.QueryRowContext(ctx, `SELECT DB_NAME()`).Scan(&db); err != nil {
		return nil, err
	}
	err = scanRows(ctx, conn, `SELECT name, base_object_name FROM sys.synonyms WHERE schema_id = SCHEMA_ID(@p1)
ORDER BY create_date, object_id`, []any{schema}, func(r *sql.Rows) error {
		var name, target string
		if err := r.Scan(&name, &target); err != nil {
			return err
		}
		out = append(out, &object{kind: "synonym", name: name, drop: "DROP SYNONYM " + msQuote(name),
			create: "CREATE SYNONYM " + msQuote(name) + " FOR " + strings.TrimPrefix(target, msQuote(db)+".")})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect synonyms: %w", err)
	}
	return out, nil
}

func inspectSQLServerSequences(ctx context.Context, conn *sql.Conn, schema string) ([]*object, error) {
	var out []*object
	err := scanRows(ctx, conn, `SELECT name, TYPE_NAME(user_type_id), precision, scale, CAST(start_value AS nvarchar(40)),
CAST(increment AS nvarchar(40)), CAST(minimum_value AS nvarchar(40)), CAST(maximum_value AS nvarchar(40)), is_cycling
FROM sys.sequences WHERE schema_id = SCHEMA_ID(@p1) ORDER BY object_id`, []any{schema}, func(r *sql.Rows) error {
		var name, typ, start, step, minimum, maximum string
		var precision, scale int
		var cycle bool
		if err := r.Scan(&name, &typ, &precision, &scale, &start, &step, &minimum, &maximum, &cycle); err != nil {
			return err
		}
		fixed := "AS " + msType(typ, 0, precision, scale) + " START WITH " + start
		rest := "INCREMENT BY " + step + " MINVALUE " + minimum + " MAXVALUE " + maximum + " NO CYCLE"
		if cycle {
			rest = strings.TrimSuffix(rest, "NO CYCLE") + "CYCLE"
		}
		out = append(out, &object{kind: "sequence", name: msQuote(name), fixed: fixed,
			create: "CREATE SEQUENCE " + msQuote(name) + " " + fixed + " " + rest,
			alter:  "ALTER SEQUENCE " + msQuote(name) + " " + rest, drop: "DROP SEQUENCE " + msQuote(name)})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect sequences: %w", err)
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

func planObjects(from, to []*object, changedTables, retyped map[string]bool) (drops, creates []string) {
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
			typed := mentions(o, retyped)
			if changed && !typed && n != nil && strings.HasPrefix(strings.ToUpper(n.create), "CREATE OR REPLACE ") {
				replace[o.key()] = true
				continue
			}
			routine := o.kind == "function" || o.kind == "procedure" || o.kind == "event"
			if changed || typed || o.table != "" && affected[strings.ToLower(o.table)] || !routine && mentions(o, affected) {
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

func changedTables(from, to *schemaModel, sqlite bool, retyped map[string]bool) map[string]bool {
	out := map[string]bool{}
	for name, ft := range from.tables {
		tt := to.tables[name]
		if tt == nil || sqlite && sqliteTableChanged(ft, tt) {
			out[name] = true
			continue
		}
		for _, c := range ft.columns {
			typ, _, _ := strings.Cut(c.typ, " COLLATE ")
			if n := tt.column(c.name); n == nil || !n.same(c) || retyped[strings.ToLower(unquote(strings.TrimSuffix(typ, "[]")))] {
				out[name] = true
			}
		}
	}
	return out
}

func retypedNames(from, to []*object) map[string]bool {
	desired := map[string]*object{}
	for _, o := range to {
		desired[o.key()] = o
	}
	out := map[string]bool{}
	for grew := true; grew; {
		grew = false
		for _, o := range from {
			name := objectName(o)
			if out[name] {
				continue
			}
			if n := desired[o.key()]; n == nil || n.create != o.create || n.alter == "" && mentions(o, out) {
				out[name], grew = true, true
			}
		}
	}
	return out
}

func planTypes(from, to []*object, recreate func(o, n *object) (stmts []string, retired string)) (before, after []string) {
	redo := retypedNames(from, to)
	current := map[string]*object{}
	for _, o := range from {
		current[o.key()] = o
	}
	desired := map[string]bool{}
	retired := map[string]string{}
	for _, n := range orderObjects(to) {
		desired[n.key()] = true
		o := current[n.key()]
		switch {
		case o == nil:
			before = append(before, n.create)
		case n.alter != "" && o.fixed == n.fixed:
			if o.create != n.create {
				before = append(before, n.alter)
			}
		case redo[objectName(o)]:
			var stmts []string
			stmts, retired[o.key()] = recreate(o, n)
			before = append(before, stmts...)
		}
	}
	ordered := orderObjects(from)
	for i := len(ordered) - 1; i >= 0; i-- {
		o := ordered[i]
		if !desired[o.key()] {
			after = append(after, o.drop)
		} else if drop := retired[o.key()]; drop != "" {
			after = append(after, drop)
		}
	}
	return before, after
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
