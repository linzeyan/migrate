package datasync

import (
	"context"
	"database/sql"
	"strings"
)

// inspect reads every base table of the connection's current schema.
// cross says the rows will go to a different engine family, which changes
// how some types are read (a PostgreSQL array becomes JSON).
func inspect(ctx context.Context, conn *sql.Conn, family string, cross bool) ([]*table, error) {
	var tables []*table
	byName := map[string]*table{}
	add := func(name string, c *column) {
		t := byName[name]
		if t == nil {
			t = &table{name: name}
			byName[name] = t
			tables = append(tables, t)
		}
		t.cols = append(t.cols, c)
	}
	classify := func(tbl string, c *column, err error) {
		c.err = err
		add(tbl, c)
	}

	switch family {
	case "postgres":
		rows, err := conn.QueryContext(ctx, `
SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, t.typtype, t.typcategory
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_type t ON t.oid = a.atttypid
WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY c.relname, a.attnum`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tbl, typtype, category string
			c := &column{}
			if err := rows.Scan(&tbl, &c.name, &c.native, &c.nullable, &typtype, &category); err != nil {
				rows.Close()
				return nil, err
			}
			classify(tbl, c, classifyPostgres(c, typtype, category, cross))
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	case "mysql":
		rows, err := conn.QueryContext(ctx, `
SELECT c.table_name, c.column_name, c.column_type, c.is_nullable = 'YES'
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE c.table_schema = DATABASE() AND t.table_type = 'BASE TABLE'
ORDER BY c.table_name, c.ordinal_position`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tbl string
			c := &column{}
			if err := rows.Scan(&tbl, &c.name, &c.native, &c.nullable); err != nil {
				rows.Close()
				return nil, err
			}
			classify(tbl, c, classifyMySQL(c))
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	case "sqlserver":
		rows, err := conn.QueryContext(ctx, `
SELECT c.table_name, c.column_name, c.data_type, c.character_maximum_length, c.numeric_precision,
       c.numeric_scale, c.datetime_precision, CASE WHEN c.is_nullable = 'YES' THEN 1 ELSE 0 END,
       COALESCE(c.collation_name, ''), COALESCE(CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS int), 0)
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE c.table_schema = SCHEMA_NAME() AND t.table_type = 'BASE TABLE'
  AND OBJECTPROPERTY(OBJECT_ID(QUOTENAME(c.table_schema) + '.' + QUOTENAME(c.table_name)), 'IsMSShipped') = 0
ORDER BY c.table_name, c.ordinal_position`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tbl, dataType string
			var length, prec, scale, dtPrec sql.NullInt64
			c := &column{}
			if err := rows.Scan(&tbl, &c.name, &dataType, &length, &prec, &scale, &dtPrec, &c.nullable, &c.collation, &c.codePage); err != nil {
				rows.Close()
				return nil, err
			}
			dataType = strings.ToLower(dataType)
			if dataType != "char" && dataType != "varchar" && dataType != "text" {
				c.codePage = 0
			}
			c.native = sqlServerNative(dataType, length.Int64, prec.Int64, scale.Int64, dtPrec.Int64)
			classify(tbl, c, classifySQLServer(c, dataType, length.Int64, prec.Int64, scale.Int64))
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
				classify(tbl, c, classifySQLite(c))
			}
			if err := closeRows(rows); err != nil {
				return nil, err
			}
			t := byName[tbl]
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

	var pkQuery string
	switch family {
	case "postgres":
		pkQuery = `
SELECT c.relname, a.attname
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
WHERE i.indisprimary AND n.nspname = current_schema()
ORDER BY c.relname, array_position(i.indkey::int2[], a.attnum)`
	case "mysql":
		pkQuery = `
SELECT table_name, column_name FROM information_schema.key_column_usage
WHERE table_schema = DATABASE() AND constraint_name = 'PRIMARY'
ORDER BY table_name, ordinal_position`
	default:
		pkQuery = `
SELECT tc.table_name, k.column_name
FROM information_schema.table_constraints tc
JOIN information_schema.key_column_usage k
  ON k.constraint_name = tc.constraint_name AND k.table_schema = tc.table_schema AND k.table_name = tc.table_name
WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = SCHEMA_NAME()
ORDER BY tc.table_name, k.ordinal_position`
	}
	rows, err := conn.QueryContext(ctx, pkQuery)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var tbl, col string
		if err := rows.Scan(&tbl, &col); err != nil {
			rows.Close()
			return nil, err
		}
		if t := byName[tbl]; t != nil {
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
