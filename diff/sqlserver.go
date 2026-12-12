package diff

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

type msDDL struct{ from *schemaModel }

func msQuote(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

func msQuoteAll(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = msQuote(n)
	}
	return strings.Join(q, ", ")
}

func (msDDL) types(from, to *schemaModel) (before, after []string, transactional bool) {
	before, after = planTypes(from.types, to.types, func(o, n *object) ([]string, string) {
		return []string{o.drop, n.create}, ""
	})
	return before, after, true
}

func msString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

const (
	msUniqueDef = `'UNIQUE ' + i.type_desc COLLATE DATABASE_DEFAULT + ' (' + (SELECT STRING_AGG(QUOTENAME(COL_NAME(ic.object_id, ic.column_id)) +
  CASE WHEN ic.is_descending_key = 1 THEN ' DESC' ELSE '' END, ', ') WITHIN GROUP (ORDER BY ic.key_ordinal)
  FROM sys.index_columns ic WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0) + ')'`
	msForeignKeyDef = `'FOREIGN KEY (' + (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.parent_object_id, k.parent_column_id)), ', ')
  WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns k WHERE k.constraint_object_id = f.object_id) +
  ') REFERENCES ' + QUOTENAME(OBJECT_NAME(f.referenced_object_id)) + ' (' + (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.referenced_object_id, k.referenced_column_id)), ', ')
  WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns k WHERE k.constraint_object_id = f.object_id) +
  ') ON DELETE ' + REPLACE(f.delete_referential_action_desc COLLATE DATABASE_DEFAULT, '_', ' ') + ' ON UPDATE ' + REPLACE(f.update_referential_action_desc COLLATE DATABASE_DEFAULT, '_', ' ')`
)

func inspectSQLServer(ctx context.Context, conn *sql.Conn, schema string) (*schemaModel, error) {
	var collation string
	if err := conn.QueryRowContext(ctx, `SELECT CAST(DATABASEPROPERTYEX(DB_NAME(), 'Collation') AS nvarchar(128))`).Scan(&collation); err != nil {
		return nil, err
	}
	s := &schemaModel{tables: map[string]*table{}}
	err := scanRows(ctx, conn, `SELECT t.name, c.name, ty.name, c.max_length, c.precision, c.scale, c.is_nullable,
COALESCE(c.collation_name, ''), c.is_identity, COALESCE(CAST(ic.seed_value AS bigint), 0), COALESCE(CAST(ic.increment_value AS bigint), 0),
COALESCE(cc.definition, ''), CAST(COALESCE(cc.is_persisted, 0) AS bit),
COALESCE(dc.name, ''), COALESCE(dc.definition, ''), CAST(COALESCE(dc.is_system_named, 0) AS bit)
FROM sys.tables t JOIN sys.columns c ON c.object_id = t.object_id
JOIN sys.types ty ON ty.user_type_id = c.user_type_id
LEFT JOIN sys.identity_columns ic ON ic.object_id = c.object_id AND ic.column_id = c.column_id
LEFT JOIN sys.computed_columns cc ON cc.object_id = c.object_id AND cc.column_id = c.column_id
LEFT JOIN sys.default_constraints dc ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
WHERE t.schema_id = SCHEMA_ID(@p1) ORDER BY t.name, c.column_id`, []any{schema}, func(r *sql.Rows) error {
		var tbl, typ, coll, computed, defName, def string
		var length, precision, scale int
		var identity, persisted, systemNamed bool
		var seed, step int64
		c := &column{}
		if err := r.Scan(&tbl, &c.name, &typ, &length, &precision, &scale, &c.null, &coll, &identity, &seed, &step,
			&computed, &persisted, &defName, &def, &systemNamed); err != nil {
			return err
		}
		c.typ = msType(typ, length, precision, scale)
		if coll != "" && coll != collation {
			c.typ += " COLLATE " + coll
		}
		switch {
		case computed != "":
			c.extra = "AS " + computed
			if persisted {
				c.extra += " PERSISTED"
			}
		case identity:
			c.extra = "IDENTITY(" + strconv.FormatInt(seed, 10) + "," + strconv.FormatInt(step, 10) + ")"
		}
		if def != "" {
			c.def = "DEFAULT " + def
			if !systemNamed {
				c.defName = defName
				c.def = "CONSTRAINT " + msQuote(defName) + " " + c.def
			}
		}
		t := s.table(tbl)
		t.columns = append(t.columns, c)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect columns: %w", err)
	}
	err = scanRows(ctx, conn, `SELECT t.name, k.name, k.is_system_named, i.type_desc, COL_NAME(ic.object_id, ic.column_id)
FROM sys.key_constraints k JOIN sys.tables t ON t.object_id = k.parent_object_id
JOIN sys.indexes i ON i.object_id = k.parent_object_id AND i.index_id = k.unique_index_id
JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0
WHERE t.schema_id = SCHEMA_ID(@p1) AND k.type = 'PK' ORDER BY t.name, ic.key_ordinal`, []any{schema}, func(r *sql.Rows) error {
		var tbl, name, kind, col string
		var systemNamed bool
		if err := r.Scan(&tbl, &name, &systemNamed, &kind, &col); err != nil {
			return err
		}
		t := s.table(tbl)
		if !systemNamed {
			t.pkName = name
		}
		t.pkType, t.pk = kind, append(t.pk, col)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect primary keys: %w", err)
	}
	err = scanRows(ctx, conn, `SELECT t.name, i.name, i.is_unique, i.is_unique_constraint,
CAST(COALESCE(k.is_system_named, 0) AS bit), `+msUniqueDef+`,
i.type_desc COLLATE DATABASE_DEFAULT + ' (' + (SELECT STRING_AGG(QUOTENAME(COL_NAME(ic.object_id, ic.column_id)) +
  CASE WHEN ic.is_descending_key = 1 THEN ' DESC' ELSE '' END, ', ') WITHIN GROUP (ORDER BY ic.key_ordinal)
  FROM sys.index_columns ic WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.key_ordinal > 0) + ')' +
COALESCE(' INCLUDE (' + (SELECT STRING_AGG(QUOTENAME(COL_NAME(ic.object_id, ic.column_id)), ', ') WITHIN GROUP (ORDER BY ic.index_column_id)
  FROM sys.index_columns ic WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 1) + ')', '') +
COALESCE(' WHERE ' + i.filter_definition COLLATE DATABASE_DEFAULT, '')
FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id
LEFT JOIN sys.key_constraints k ON k.parent_object_id = i.object_id AND k.unique_index_id = i.index_id
WHERE t.schema_id = SCHEMA_ID(@p1) AND i.type > 0 AND i.is_primary_key = 0`, []any{schema}, func(r *sql.Rows) error {
		var tbl string
		var isConstraint, systemNamed bool
		var uniqueDef string
		ix := &index{}
		if err := r.Scan(&tbl, &ix.name, &ix.unique, &isConstraint, &systemNamed, &uniqueDef, &ix.def); err != nil {
			return err
		}
		key := ix.name
		if isConstraint {
			ix.con, ix.def = uniqueDef, uniqueDef
			if systemNamed {
				ix.name, key = "", uniqueDef
			}
		}
		s.table(tbl).indexes[key] = ix
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect indexes: %w", err)
	}
	err = scanRows(ctx, conn, `SELECT t.name, c.name, c.is_system_named, 'CHECK ' + c.definition COLLATE DATABASE_DEFAULT
FROM sys.check_constraints c JOIN sys.tables t ON t.object_id = c.parent_object_id
WHERE t.schema_id = SCHEMA_ID(@p1)
UNION ALL
SELECT t.name, f.name, f.is_system_named, `+msForeignKeyDef+`
FROM sys.foreign_keys f JOIN sys.tables t ON t.object_id = f.parent_object_id
WHERE t.schema_id = SCHEMA_ID(@p1)`, []any{schema}, func(r *sql.Rows) error {
		var tbl, name, def string
		var systemNamed bool
		if err := r.Scan(&tbl, &name, &systemNamed, &def); err != nil {
			return err
		}
		if systemNamed {
			name = def
		}
		t := s.table(tbl)
		if strings.HasPrefix(def, "FOREIGN KEY") {
			t.fks[name] = def
		} else {
			t.checks[name] = def
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("inspect constraints: %w", err)
	}
	return s, nil
}

func msType(name string, length, precision, scale int) string {
	size := func(n int) string {
		if length < 0 {
			return name + "(max)"
		}
		return name + "(" + strconv.Itoa(n) + ")"
	}
	switch name {
	case "varchar", "char", "varbinary", "binary":
		return size(length)
	case "nvarchar", "nchar":
		return size(length / 2)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", name, precision, scale)
	case "datetime2", "datetimeoffset", "time":
		return fmt.Sprintf("%s(%d)", name, scale)
	}
	return name
}

func (msDDL) columnDef(c *column) string {
	s := msQuote(c.name) + " "
	if strings.HasPrefix(c.extra, "AS ") {
		s += c.extra
		if !c.null {
			s += " NOT NULL"
		}
		return s
	}
	s += c.typ
	if c.extra != "" {
		s += " " + c.extra
	}
	if c.null {
		s += " NULL"
	} else {
		s += " NOT NULL"
	}
	if c.def != "" {
		s += " " + c.def
	}
	return s
}

func (d msDDL) createTable(t *table) string {
	lines := make([]string, 0, len(t.columns)+len(t.checks)+1)
	for _, c := range t.columns {
		lines = append(lines, d.columnDef(c))
	}
	if len(t.pk) > 0 {
		lines = append(lines, msPrimaryKey(t))
	}
	for _, ck := range sortedKeys(t.checks) {
		lines = append(lines, msConstraint(ck, t.checks[ck]))
	}
	return "CREATE TABLE " + msQuote(t.name) + " (\n  " + strings.Join(lines, ",\n  ") + "\n)"
}

func msPrimaryKey(t *table) string {
	pk := "PRIMARY KEY " + t.pkType + " (" + msQuoteAll(t.pk) + ")"
	if t.pkName != "" {
		pk = "CONSTRAINT " + msQuote(t.pkName) + " " + pk
	}
	return pk
}

func msConstraint(name, def string) string {
	if name == def || name == "" {
		return def
	}
	return "CONSTRAINT " + msQuote(name) + " " + def
}

func (msDDL) dropTable(t string) string { return "DROP TABLE " + msQuote(t) }

func (d msDDL) addColumn(t string, c *column) string {
	return "ALTER TABLE " + msQuote(t) + " ADD " + d.columnDef(c)
}

func (d msDDL) dropColumn(t, c string) string {
	var out []string
	if ft := d.from.tables[t]; ft != nil {
		if col := ft.column(c); col != nil && col.def != "" {
			out = append(out, d.dropDefault(t, col))
		}
	}
	out = append(out, "ALTER TABLE "+msQuote(t)+" DROP COLUMN "+msQuote(c))
	return strings.Join(out, ";\n")
}

func (d msDDL) dropDefault(t string, c *column) string {
	if c.defName != "" {
		return d.dropNamed(t, c.defName)
	}
	return msDropLookup(t, `SELECT name FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID(`+msString(msQuote(t))+
		`) AND parent_column_id = COLUMNPROPERTY(OBJECT_ID(`+msString(msQuote(t))+`), `+msString(c.name)+`, 'ColumnId')`)
}

func (msDDL) dropNamed(t, name string) string {
	return "ALTER TABLE " + msQuote(t) + " DROP CONSTRAINT " + msQuote(name)
}

func msDropLookup(t, lookup string) string {
	return "DECLARE @name sysname = (" + lookup + ");\nDECLARE @drop nvarchar(max) = " +
		msString("ALTER TABLE "+msQuote(t)+" DROP CONSTRAINT ") + " + QUOTENAME(@name);\nEXEC (@drop)"
}

func (d msDDL) alterColumn(t string, from, to *column) []string {
	if from.extra != to.extra {
		return []string{d.dropColumn(t, from.name), d.addColumn(t, to)}
	}
	var out []string
	retype := !strings.EqualFold(from.typ, to.typ) || from.null != to.null
	redefault := from.def != to.def || retype
	if redefault && from.def != "" {
		out = append(out, d.dropDefault(t, from))
	}
	if retype {
		null := " NULL"
		if !to.null {
			null = " NOT NULL"
		}
		out = append(out, "ALTER TABLE "+msQuote(t)+" ALTER COLUMN "+msQuote(to.name)+" "+to.typ+null)
	}
	if redefault && to.def != "" {
		out = append(out, "ALTER TABLE "+msQuote(t)+" ADD "+to.def+" FOR "+msQuote(to.name))
	}
	return out
}

func (d msDDL) primaryKey(t string, from, to *table) (drop, add []string) {
	if len(from.pk) > 0 {
		if from.pkName != "" {
			drop = []string{d.dropNamed(t, from.pkName)}
		} else {
			drop = []string{msDropLookup(t, `SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(`+msString(msQuote(t))+`) AND type = 'PK'`)}
		}
	}
	if len(to.pk) > 0 {
		add = []string{"ALTER TABLE " + msQuote(t) + " ADD " + msPrimaryKey(to)}
	}
	return drop, add
}

func (d msDDL) createIndex(t string, ix *index) string {
	if ix.con != "" {
		return "ALTER TABLE " + msQuote(t) + " ADD " + msConstraint(ix.name, ix.con)
	}
	kind, rest, _ := strings.Cut(ix.def, " ")
	if ix.unique {
		kind = "UNIQUE " + kind
	}
	return "CREATE " + kind + " INDEX " + msQuote(ix.name) + " ON " + msQuote(t) + " " + rest
}

func (d msDDL) dropIndex(t string, ix *index) string {
	switch {
	case ix.con == "":
		return "DROP INDEX " + msQuote(ix.name) + " ON " + msQuote(t)
	case ix.name != "":
		return d.dropNamed(t, ix.name)
	}
	return msDropLookup(t, `SELECT k.name FROM sys.key_constraints k JOIN sys.indexes i ON i.object_id = k.parent_object_id AND i.index_id = k.unique_index_id
WHERE k.parent_object_id = OBJECT_ID(`+msString(msQuote(t))+`) AND k.type = 'UQ' AND `+msUniqueDef+` = `+msString(ix.con))
}

func (msDDL) addConstraint(t, name, def string) string {
	return "ALTER TABLE " + msQuote(t) + " ADD " + msConstraint(name, def)
}

func (d msDDL) dropForeignKey(t, name string) string {
	if !strings.HasPrefix(name, "FOREIGN KEY (") {
		return d.dropNamed(t, name)
	}
	return msDropLookup(t, `SELECT f.name FROM sys.foreign_keys f WHERE f.parent_object_id = OBJECT_ID(`+msString(msQuote(t))+`) AND `+
		msForeignKeyDef+` = `+msString(name))
}

func (d msDDL) dropCheck(t, name string) string {
	def, ok := strings.CutPrefix(name, "CHECK ")
	if !ok {
		return d.dropNamed(t, name)
	}
	return msDropLookup(t, `SELECT name FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(`+msString(msQuote(t))+`) AND definition = `+msString(def))
}
