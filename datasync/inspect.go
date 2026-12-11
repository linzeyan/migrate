package datasync

import (
	"context"
	"database/sql"
	"slices"
	"strings"
)

// inSchemas is the condition that the schema col names is one of schemas,
// or the current schema when there are none, and its arguments.
func inSchemas(family, col string, schemas []string) (string, []any) {
	if len(schemas) == 0 {
		switch family {
		case "postgres":
			return col + " = current_schema()", nil
		case "mysql":
			return col + " = DATABASE()", nil
		}
		return col + " = SCHEMA_NAME()", nil
	}
	marks := make([]string, len(schemas))
	args := make([]any, len(schemas))
	for i, s := range schemas {
		marks[i], args[i] = placeholder(family, i+1), s
	}
	return col + " IN (" + strings.Join(marks, ", ") + ")", args
}

// inspect reads every base table of schemas, or of the connection's current
// schema when there are none; SQLite has only that. cross says the rows will
// go to a different engine family, which changes how some types are read (a
// PostgreSQL array becomes JSON).
func inspect(ctx context.Context, conn *sql.Conn, family string, cross bool, schemas []string) ([]*table, error) {
	var tables []*table
	byName := map[string]*table{}
	find := func(schema, name string) *table {
		if len(schemas) == 0 {
			schema = ""
		}
		return byName[schema+"\x00"+name]
	}
	add := func(schema, name string, c *column) {
		t := find(schema, name)
		if t == nil {
			t = &table{name: name}
			if len(schemas) > 0 {
				t.schema = schema
			}
			byName[t.schema+"\x00"+name] = t
			tables = append(tables, t)
		}
		t.cols = append(t.cols, c)
	}
	classify := func(schema, tbl string, c *column, err error) {
		c.err = err
		add(schema, tbl, c)
	}

	switch family {
	case "postgres":
		cond, args := inSchemas(family, "n.nspname", schemas)
		rows, err := conn.QueryContext(ctx, `
SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, t.typtype, t.typcategory
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_type t ON t.oid = a.atttypid
WHERE `+cond+` AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY n.nspname, c.relname, a.attnum`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var schema, tbl, typtype, category string
			c := &column{}
			if err := rows.Scan(&schema, &tbl, &c.name, &c.native, &c.nullable, &typtype, &category); err != nil {
				rows.Close()
				return nil, err
			}
			classify(schema, tbl, c, classifyPostgres(c, typtype, category, cross))
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	case "mysql":
		cond, args := inSchemas(family, "c.table_schema", schemas)
		rows, err := conn.QueryContext(ctx, `
SELECT c.table_schema, c.table_name, c.column_name, c.column_type, c.is_nullable = 'YES'
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE `+cond+` AND t.table_type = 'BASE TABLE'
ORDER BY c.table_schema, c.table_name, c.ordinal_position`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var schema, tbl string
			c := &column{}
			if err := rows.Scan(&schema, &tbl, &c.name, &c.native, &c.nullable); err != nil {
				rows.Close()
				return nil, err
			}
			classify(schema, tbl, c, classifyMySQL(c))
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	case "sqlserver":
		cond, args := inSchemas(family, "c.table_schema", schemas)
		rows, err := conn.QueryContext(ctx, `
SELECT c.table_schema, c.table_name, c.column_name, c.data_type, c.character_maximum_length, c.numeric_precision,
       c.numeric_scale, c.datetime_precision, CASE WHEN c.is_nullable = 'YES' THEN 1 ELSE 0 END,
       COALESCE(c.collation_name, ''), COALESCE(CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS int), 0)
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE `+cond+` AND t.table_type = 'BASE TABLE'
  AND OBJECTPROPERTY(OBJECT_ID(QUOTENAME(c.table_schema) + '.' + QUOTENAME(c.table_name)), 'IsMSShipped') = 0
ORDER BY c.table_schema, c.table_name, c.ordinal_position`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var schema, tbl, dataType string
			var length, prec, scale, dtPrec sql.NullInt64
			c := &column{}
			if err := rows.Scan(&schema, &tbl, &c.name, &dataType, &length, &prec, &scale, &dtPrec, &c.nullable, &c.collation, &c.codePage); err != nil {
				rows.Close()
				return nil, err
			}
			dataType = strings.ToLower(dataType)
			if dataType != "char" && dataType != "varchar" && dataType != "text" {
				c.codePage = 0
			}
			c.native = sqlServerNative(dataType, length.Int64, prec.Int64, scale.Int64, dtPrec.Int64)
			classify(schema, tbl, c, classifySQLServer(c, dataType, length.Int64, prec.Int64, scale.Int64))
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	default:
		names, err := queryStrings(ctx, conn, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
		if err != nil {
			return nil, err
		}
		for _, tbl := range names {
			rows, err := conn.QueryContext(ctx, `SELECT name, type, "notnull", pk FROM pragma_table_info(?) ORDER BY cid`, tbl)
			if err != nil {
				return nil, err
			}
			var keys []string
			keyPos := map[string]int{}
			for rows.Next() {
				var notNull bool
				var pk int
				c := &column{}
				if err := rows.Scan(&c.name, &c.native, &notNull, &pk); err != nil {
					rows.Close()
					return nil, err
				}
				c.nullable = !notNull && pk == 0
				if pk > 0 {
					keyPos[c.name] = pk
					keys = append(keys, c.name)
				}
				classify("", tbl, c, classifySQLite(c))
			}
			if err := closeRows(rows); err != nil {
				return nil, err
			}
			t := find("", tbl)
			for range keys {
				t.key = append(t.key, nil)
			}
			for name, pos := range keyPos {
				t.key[pos-1] = t.col(name)
			}
		}
	}
	if family == "sqlite" {
		return tables, nil
	}

	var pkQuery, cond string
	var args []any
	switch family {
	case "postgres":
		cond, args = inSchemas(family, "n.nspname", schemas)
		pkQuery = `
SELECT n.nspname, c.relname, a.attname
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
WHERE i.indisprimary AND ` + cond + `
ORDER BY n.nspname, c.relname, array_position(i.indkey::int2[], a.attnum)`
	case "mysql":
		cond, args = inSchemas(family, "table_schema", schemas)
		pkQuery = `
SELECT table_schema, table_name, column_name FROM information_schema.key_column_usage
WHERE ` + cond + ` AND constraint_name = 'PRIMARY'
ORDER BY table_schema, table_name, ordinal_position`
	default:
		cond, args = inSchemas(family, "tc.table_schema", schemas)
		pkQuery = `
SELECT tc.table_schema, tc.table_name, k.column_name
FROM information_schema.table_constraints tc
JOIN information_schema.key_column_usage k
  ON k.constraint_name = tc.constraint_name AND k.table_schema = tc.table_schema AND k.table_name = tc.table_name
WHERE tc.constraint_type = 'PRIMARY KEY' AND ` + cond + `
ORDER BY tc.table_schema, tc.table_name, k.ordinal_position`
	}
	rows, err := conn.QueryContext(ctx, pkQuery, args...)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var schema, tbl, col string
		if err := rows.Scan(&schema, &tbl, &col); err != nil {
			rows.Close()
			return nil, err
		}
		if t := find(schema, tbl); t != nil {
			t.key = append(t.key, t.col(col))
		}
	}
	return tables, closeRows(rows)
}

func closeRows(rows *sql.Rows) error {
	err := rows.Err()
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	return err
}

func queryStrings(ctx context.Context, conn *sql.Conn, q string, args ...any) ([]string, error) {
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, s)
	}
	return out, closeRows(rows)
}

// index is a secondary index of a source table, by its key columns.
type index struct {
	name   string
	unique bool
	cols   []string
	// to are the columns on the target, set when the index can be copied.
	to []string
	// problem says why the index cannot be copied, such as an expression
	// or a condition in it.
	problem string
}

// inspectIndexes reads the secondary indexes of tables, unique constraints
// included, into t.indexes.
func inspectIndexes(ctx context.Context, conn *sql.Conn, family string, tables []*table) error {
	byName := map[string]*table{}
	for _, t := range tables {
		byName[t.schema+"\x00"+t.name] = t
	}
	in := schemas(tables, func(t *table) string { return t.schema })
	var q, cond string
	var args []any
	switch family {
	case "postgres":
		cond, args = inSchemas(family, "n.nspname", in)
		q = `
SELECT n.nspname, c.relname, i.relname, ix.indisunique, ix.indexprs IS NOT NULL OR ix.indpred IS NOT NULL OR ix.indnkeyatts < ix.indnatts,
       COALESCE((SELECT string_agg(a.attname, chr(1) ORDER BY k.ord) FROM unnest(ix.indkey) WITH ORDINALITY k(attnum, ord)
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum WHERE k.ord <= ix.indnkeyatts), '')
FROM pg_index ix
JOIN pg_class i ON i.oid = ix.indexrelid
JOIN pg_class c ON c.oid = ix.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE ` + cond + ` AND NOT ix.indisprimary
ORDER BY n.nspname, c.relname, i.relname`
	case "mysql":
		cond, args = inSchemas(family, "table_schema", in)
		q = `
SELECT table_schema, table_name, index_name, MAX(non_unique) = 0, MAX(column_name IS NULL OR sub_part IS NOT NULL) = 1,
       GROUP_CONCAT(COALESCE(column_name, '') ORDER BY seq_in_index SEPARATOR '` + "\x01" + `')
FROM information_schema.statistics
WHERE ` + cond + ` AND index_name <> 'PRIMARY'
GROUP BY table_schema, table_name, index_name
ORDER BY table_schema, table_name, index_name`
	case "sqlserver":
		cond, args = inSchemas(family, "SCHEMA_NAME(t.schema_id)", in)
		q = `
SELECT SCHEMA_NAME(t.schema_id), t.name, i.name, i.is_unique, CAST(i.has_filter AS bit),
       STRING_AGG(c.name, CHAR(1)) WITHIN GROUP (ORDER BY ic.key_ordinal)
FROM sys.indexes i
JOIN sys.tables t ON t.object_id = i.object_id
JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0
JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE ` + cond + ` AND i.is_primary_key = 0 AND i.type IN (1, 2)
GROUP BY t.schema_id, t.name, i.name, i.is_unique, i.has_filter
ORDER BY t.schema_id, t.name, i.name`
	default:
		for _, t := range tables {
			rows, err := conn.QueryContext(ctx, `SELECT l.name, l."unique", l.partial,
       COALESCE((SELECT group_concat(COALESCE(name, ''), char(1)) FROM (SELECT name FROM pragma_index_info(l.name) ORDER BY seqno)), '')
FROM pragma_index_list(?) l WHERE l.origin <> 'pk' ORDER BY l.name`, t.name)
			if err != nil {
				return err
			}
			for rows.Next() {
				var ix index
				var partial bool
				var cols string
				if err := rows.Scan(&ix.name, &ix.unique, &partial, &cols); err != nil {
					rows.Close()
					return err
				}
				t.indexes = append(t.indexes, newIndex(ix, partial, cols))
			}
			if err := closeRows(rows); err != nil {
				return err
			}
		}
		return nil
	}
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		var schema, tbl, cols string
		var ix index
		var other bool
		if err := rows.Scan(&schema, &tbl, &ix.name, &ix.unique, &other, &cols); err != nil {
			rows.Close()
			return err
		}
		if len(in) == 0 {
			schema = ""
		}
		if t := byName[schema+"\x00"+tbl]; t != nil {
			t.indexes = append(t.indexes, newIndex(ix, other, cols))
		}
	}
	return closeRows(rows)
}

// newIndex completes ix from its key columns, separated by \x01, an empty
// name standing for an expression; other says the index has an expression,
// a condition, included columns or a prefix length.
func newIndex(ix index, other bool, cols string) index {
	ix.cols = strings.Split(cols, "\x01")
	if other || slices.Contains(ix.cols, "") {
		ix.problem = "it has an expression, a condition, included columns or a prefix length"
	}
	return ix
}
