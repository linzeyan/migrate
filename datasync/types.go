package datasync

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

type kind int

const (
	kindBool kind = iota + 1
	kindInt16
	kindInt32
	kindInt64
	kindDecimal
	kindFloat32
	kindFloat64
	kindString
	kindBytes
	kindDate
	kindTime
	kindTimestamp
	kindTimestampTZ
	kindJSON
	kindUUID
)

var kindNames = map[kind]string{
	kindBool: "bool", kindInt16: "int16", kindInt32: "int32", kindInt64: "int64",
	kindDecimal: "decimal", kindFloat32: "float32", kindFloat64: "float64",
	kindString: "string", kindBytes: "bytes", kindDate: "date", kindTime: "time",
	kindTimestamp: "timestamp", kindTimestampTZ: "timestamptz", kindJSON: "json", kindUUID: "uuid",
}

func (k kind) String() string { return kindNames[k] }

type column struct {
	name     string
	native   string
	kind     kind
	size     int
	fixed    bool
	prec     int
	scale    int
	nullable bool
	expr     string
	added    bool
	err      error
	to       string
	dst      *column
	// collation and codePage are SQL Server's for character columns.
	collation string
	codePage  int
}

type table struct {
	name string
	to   string
	cols []*column
	key  []*column
	// schema is the table's schema, "" for the connection's current one;
	// dstSchema is the target's schema for it.
	schema, dstSchema string
	// source is every column the source table has, when cols holds only
	// some of them or columns Options.Add computes.
	source []*column
	where  string
	// targetWhere, targetAdd and onDelete are Options.TargetWhere,
	// TargetAdd and OnDelete for this table.
	targetWhere string
	targetAdd   []targetExpr
	onDelete    string
	// grow is set when the job copied the table before: columns the target
	// lacks are the source's new columns, added instead of refused. recopy
	// is set by the store that added them: the rows copied before lack them.
	grow, recopy bool
	// created is set when this run created the target table, which then
	// holds no row a page of the copy writes.
	created bool
	// indexes are the source's secondary indexes, with Options.Indexes.
	indexes []index
	// notes are what Progress reports about the table besides its rows,
	// such as an index that could not be copied.
	notes []string
}

// hasUnique says the target gets a unique index of t.
func (t *table) hasUnique() bool {
	for _, ix := range t.indexes {
		if ix.unique && ix.problem == "" {
			return true
		}
	}
	return false
}

// targetExpr is a column the target computes when a row is written.
type targetExpr struct {
	name, typ, expr string
}

// id names t in checkpoints, progress and messages: schema.table, or the
// table alone in the current schema.
func (t *table) id() string {
	if t.schema != "" {
		return t.schema + "." + t.name
	}
	return t.name
}

// schemas lists the schemas of tables that of gives, nil when every one is
// the current schema.
func schemas(tables []*table, of func(*table) string) []string {
	var out []string
	for _, t := range tables {
		if s := of(t); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// sourceCols is every column of the source table, in its order.
func (t *table) sourceCols() []*column {
	if t.source != nil {
		return t.source
	}
	return t.cols
}

func (t *table) col(name string) *column {
	for _, c := range t.cols {
		if c.name == name {
			return c
		}
	}
	return nil
}

func (t *table) isKey(c *column) bool {
	for _, k := range t.key {
		if k == c {
			return true
		}
	}
	return false
}

type typeSpec struct {
	base   string
	params []string
}

func parseType(s string) typeSpec {
	s = strings.ToLower(strings.TrimSpace(s))
	i := strings.IndexByte(s, '(')
	if i < 0 {
		return typeSpec{base: strings.Join(strings.Fields(s), " ")}
	}
	j := strings.LastIndexByte(s, ')')
	if j < i {
		return typeSpec{base: strings.Join(strings.Fields(s), " ")}
	}
	var params []string
	for p := range strings.SplitSeq(s[i+1:j], ",") {
		params = append(params, strings.TrimSpace(p))
	}
	return typeSpec{base: strings.Join(strings.Fields(s[:i]+" "+s[j+1:]), " "), params: params}
}

func (t typeSpec) num(i int) int {
	if i >= len(t.params) {
		return 0
	}
	n, err := strconv.Atoi(t.params[i])
	if err != nil {
		return 0
	}
	return n
}

func setDecimal(c *column, t typeSpec) {
	c.kind, c.prec, c.scale = kindDecimal, t.num(0), t.num(1)
}

func setString(c *column, size int, fixed bool) {
	c.kind, c.size, c.fixed = kindString, size, fixed
}

func setBytes(c *column, size int, fixed bool) {
	c.kind, c.size, c.fixed = kindBytes, size, fixed
}

func classifyPostgres(c *column, typtype, category string, cross bool) error {
	t := parseType(c.native)
	q := quoteIdent("postgres", c.name)
	switch {
	case category == "A":
		c.kind = kindString
		if cross {
			c.kind, c.expr = kindJSON, "to_jsonb("+q+")::text"
		} else {
			c.expr = q + "::text"
		}
		return nil
	case typtype == "e":
		setString(c, 0, false)
		c.native, c.expr = "", q+"::text"
		return nil
	}
	switch t.base {
	case "boolean":
		c.kind = kindBool
	case "smallint":
		c.kind = kindInt16
	case "integer":
		c.kind = kindInt32
	case "bigint":
		c.kind = kindInt64
	case "numeric":
		setDecimal(c, t)
	case "money":
		c.kind, c.prec, c.scale, c.expr = kindDecimal, 19, 2, q+"::numeric"
	case "real":
		c.kind = kindFloat32
	case "double precision":
		c.kind = kindFloat64
	case "character varying":
		setString(c, t.num(0), false)
	case "character":
		setString(c, max(t.num(0), 1), true)
	case "text", "name", "citext":
		setString(c, 0, false)
	case "bytea":
		setBytes(c, 0, false)
	case "date":
		c.kind = kindDate
	case "time without time zone":
		c.kind = kindTime
	case "timestamp without time zone":
		c.kind = kindTimestamp
	case "timestamp with time zone":
		c.kind = kindTimestampTZ
	case "json", "jsonb":
		c.kind = kindJSON
	case "uuid":
		c.kind = kindUUID
	case "time with time zone", "interval", "inet", "cidr", "macaddr", "macaddr8", "xml",
		"bit", "bit varying", "tsvector", "tsquery", "point", "line", "lseg", "box", "path", "polygon", "circle":
		setString(c, 0, false)
		c.expr = q + "::text"
	default:
		return fmt.Errorf("type %s is not supported", c.native)
	}
	return nil
}

func classifyMySQL(c *column) error {
	t := parseType(c.native)
	unsigned := strings.HasSuffix(t.base, " unsigned") || strings.Contains(t.base, " unsigned ")
	base := strings.Fields(t.base)[0]
	switch base {
	case "tinyint":
		if t.num(0) == 1 && !unsigned {
			c.kind = kindBool
		} else {
			c.kind = kindInt16
		}
	case "smallint":
		c.kind = kindInt16
		if unsigned {
			c.kind = kindInt32
		}
	case "mediumint":
		c.kind = kindInt32
	case "int", "integer":
		c.kind = kindInt32
		if unsigned {
			c.kind = kindInt64
		}
	case "bigint":
		c.kind = kindInt64
		if unsigned {
			c.kind, c.prec = kindDecimal, 20
		}
	case "year":
		c.kind = kindInt16
	case "bit":
		if t.num(0) <= 1 {
			c.kind = kindBool
		} else {
			setBytes(c, (t.num(0)+7)/8, true)
		}
	case "decimal", "numeric":
		setDecimal(c, t)
	case "float":
		c.kind = kindFloat32
	case "double", "real":
		c.kind = kindFloat64
	case "char":
		setString(c, max(t.num(0), 1), true)
	case "varchar":
		setString(c, t.num(0), false)
	case "tinytext", "text", "mediumtext", "longtext":
		setString(c, 0, false)
	case "enum", "set":
		setString(c, 0, false)
	case "binary":
		setBytes(c, max(t.num(0), 1), true)
	case "varbinary":
		setBytes(c, t.num(0), false)
	case "tinyblob", "blob", "mediumblob", "longblob":
		setBytes(c, 0, false)
	case "date":
		c.kind = kindDate
	case "time":
		c.kind = kindTime
	case "datetime":
		c.kind = kindTimestamp
	case "timestamp":
		c.kind = kindTimestampTZ
	case "json":
		c.kind = kindJSON
	case "uuid":
		c.kind = kindUUID
	default:
		return fmt.Errorf("type %s is not supported", c.native)
	}
	return nil
}

func classifySQLServer(c *column, dataType string, length, prec, scale int64) error {
	q := quoteIdent("sqlserver", c.name)
	size := int(length)
	if length < 0 {
		size = 0
	}
	switch dataType {
	case "bit":
		c.kind = kindBool
	case "tinyint", "smallint":
		c.kind = kindInt16
	case "int", "integer":
		c.kind = kindInt32
	case "bigint":
		c.kind = kindInt64
	case "decimal", "numeric":
		c.kind, c.prec, c.scale = kindDecimal, int(prec), int(scale)
	case "money":
		c.kind, c.prec, c.scale = kindDecimal, 19, 4
	case "smallmoney":
		c.kind, c.prec, c.scale = kindDecimal, 10, 4
	case "real":
		c.kind = kindFloat32
	case "float":
		c.kind = kindFloat64
		if prec > 0 && prec <= 24 {
			c.kind = kindFloat32
		}
	case "char", "nchar":
		setString(c, size, true)
	case "varchar", "nvarchar":
		setString(c, size, false)
	case "text", "ntext":
		setString(c, 0, false)
	case "xml":
		setString(c, 0, false)
		c.expr = "CONVERT(nvarchar(max), " + q + ")"
	case "binary":
		setBytes(c, size, true)
	case "varbinary":
		setBytes(c, size, false)
	case "image":
		setBytes(c, 0, false)
	case "date":
		c.kind = kindDate
	case "time":
		c.kind = kindTime
	case "datetime", "datetime2", "smalldatetime":
		c.kind = kindTimestamp
	case "datetimeoffset":
		c.kind = kindTimestampTZ
	case "uniqueidentifier":
		c.kind = kindUUID
		c.expr = "LOWER(CONVERT(char(36), " + q + "))"
	default:
		return fmt.Errorf("type %s is not supported", dataType)
	}
	return nil
}

func sqlServerNative(dataType string, length, prec, scale, dtPrec int64) string {
	switch dataType {
	case "char", "nchar", "varchar", "nvarchar", "binary", "varbinary":
		if length < 0 {
			return dataType + "(max)"
		}
		return fmt.Sprintf("%s(%d)", dataType, length)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", dataType, prec, scale)
	case "float":
		return fmt.Sprintf("float(%d)", prec)
	case "datetime2", "time", "datetimeoffset":
		return fmt.Sprintf("%s(%d)", dataType, dtPrec)
	}
	return dataType
}

func classifySQLite(c *column) error {
	t := parseType(c.native)
	switch b := t.base; {
	case b == "boolean" || b == "bool":
		c.kind = kindBool
	case b == "tinyint" || b == "smallint" || b == "int2":
		c.kind = kindInt16
	case b == "int" || b == "mediumint" || b == "int4":
		c.kind = kindInt32
	case strings.Contains(b, "int"):
		c.kind = kindInt64
	case strings.HasPrefix(b, "decimal") || strings.HasPrefix(b, "numeric"):
		setDecimal(c, t)
	case b == "float4":
		c.kind = kindFloat32
	case strings.Contains(b, "real") || strings.Contains(b, "floa") || strings.Contains(b, "doub"):
		c.kind = kindFloat64
	case strings.Contains(b, "char"):
		setString(c, 0, false)
	case strings.Contains(b, "text") || strings.Contains(b, "clob") || b == "":
		setString(c, 0, false)
	case strings.Contains(b, "blob"):
		setBytes(c, 0, false)
	case b == "date":
		c.kind = kindDate
	case b == "time":
		c.kind = kindTime
	case b == "datetime" || b == "timestamp":
		c.kind = kindTimestamp
	case b == "timestamptz" || b == "timestamp with time zone" || b == "datetimeoffset":
		c.kind = kindTimestampTZ
	case b == "json" || b == "jsonb":
		c.kind = kindJSON
	case b == "uuid" || b == "uniqueidentifier":
		c.kind = kindUUID
	default:
		return fmt.Errorf("type %s is not supported", c.native)
	}
	return nil
}

// columnType is the type a column gets in a table sync creates on the
// target: the source's own type when both are the same engine family,
// otherwise the closest type for the column's kind.
// keyBytes is the share of the target's index-key limit the column gets
// when it is part of the primary key, 0 when it is not.
func columnType(family, srcFamily string, c *column, keyBytes int) (string, error) {
	if c.dst != nil {
		return c.dst.native, nil
	}
	if family == srcFamily && c.native != "" {
		return c.native, nil
	}
	switch family {
	case "postgres":
		return postgresType(c), nil
	case "mysql":
		return mysqlType(c, keyBytes)
	case "sqlserver":
		return sqlServerType(c, keyBytes)
	}
	return sqliteType(c), nil
}

func postgresType(c *column) string {
	switch c.kind {
	case kindBool:
		return "boolean"
	case kindInt16:
		return "smallint"
	case kindInt32:
		return "integer"
	case kindInt64:
		return "bigint"
	case kindDecimal:
		if c.prec == 0 {
			return "numeric"
		}
		return fmt.Sprintf("numeric(%d,%d)", c.prec, c.scale)
	case kindFloat32:
		return "real"
	case kindFloat64:
		return "double precision"
	case kindString:
		switch {
		case c.size == 0:
			return "text"
		case c.fixed:
			return fmt.Sprintf("char(%d)", c.size)
		}
		return fmt.Sprintf("varchar(%d)", c.size)
	case kindBytes:
		return "bytea"
	case kindDate:
		return "date"
	case kindTime:
		return "time(6)"
	case kindTimestamp:
		return "timestamp(6)"
	case kindTimestampTZ:
		return "timestamptz(6)"
	case kindJSON:
		return "jsonb"
	}
	return "uuid"
}

// keyBudget splits the target's limit on an index key (MySQL 3072 bytes,
// SQL Server 900) among the primary key's text and binary columns, after
// setting aside 16 bytes for each other key column.
func keyBudget(family string, t *table, c *column) int {
	if !t.isKey(c) {
		return 0
	}
	total := map[string]int{"mysql": 3072, "sqlserver": 900}[family]
	variable := 0
	for _, k := range t.key {
		if k.kind == kindString || k.kind == kindBytes || k.kind == kindJSON {
			variable++
		}
	}
	if variable == 0 {
		return total
	}
	return (total - 16*(len(t.key)-variable)) / variable
}

func capSize(budget, size int) int {
	if size > 0 && size < budget {
		return size
	}
	return budget
}

const (
	mysqlMaxVarchar  = 1000
	mysqlMaxPrec     = 65
	sqlServerMaxPrec = 38
	// sqliteExactDigits is how many significant digits a REAL keeps.
	sqliteExactDigits = 15
)

func mysqlType(c *column, keyBytes int) (string, error) {
	switch c.kind {
	case kindBool:
		return "tinyint(1)", nil
	case kindInt16:
		return "smallint", nil
	case kindInt32:
		return "int", nil
	case kindInt64:
		return "bigint", nil
	case kindDecimal:
		if c.prec == 0 {
			return "decimal(65,30)", nil
		}
		if c.prec > mysqlMaxPrec {
			return "", fmt.Errorf("decimal(%d,%d) is wider than MySQL's decimal(65)", c.prec, c.scale)
		}
		return fmt.Sprintf("decimal(%d,%d)", c.prec, c.scale), nil
	case kindFloat32:
		return "float", nil
	case kindFloat64:
		return "double", nil
	case kindString:
		switch {
		case keyBytes > 0:
			n := capSize(keyBytes/4, c.size)
			if c.fixed && n == c.size && n <= 255 {
				return fmt.Sprintf("char(%d)", n), nil
			}
			return fmt.Sprintf("varchar(%d)", n), nil
		case c.fixed && c.size <= 255:
			return fmt.Sprintf("char(%d)", c.size), nil
		case c.size > 0 && c.size <= mysqlMaxVarchar:
			return fmt.Sprintf("varchar(%d)", c.size), nil
		}
		return "longtext", nil
	case kindBytes:
		switch {
		case keyBytes > 0:
			n := capSize(keyBytes, c.size)
			if c.fixed && n == c.size && n <= 255 {
				return fmt.Sprintf("binary(%d)", n), nil
			}
			return fmt.Sprintf("varbinary(%d)", n), nil
		case c.fixed && c.size <= 255:
			return fmt.Sprintf("binary(%d)", c.size), nil
		case c.size > 0 && c.size <= 3072:
			return fmt.Sprintf("varbinary(%d)", c.size), nil
		}
		return "longblob", nil
	case kindDate:
		return "date", nil
	case kindTime:
		return "time(6)", nil
	case kindTimestamp, kindTimestampTZ:
		return "datetime(6)", nil
	case kindJSON:
		return "json", nil
	}
	return "char(36)", nil
}

func sqlServerType(c *column, keyBytes int) (string, error) {
	switch c.kind {
	case kindBool:
		return "bit", nil
	case kindInt16:
		return "smallint", nil
	case kindInt32:
		return "int", nil
	case kindInt64:
		return "bigint", nil
	case kindDecimal:
		if c.prec == 0 {
			return "decimal(38,10)", nil
		}
		if c.prec > sqlServerMaxPrec {
			return "", fmt.Errorf("decimal(%d,%d) is wider than SQL Server's decimal(38)", c.prec, c.scale)
		}
		return fmt.Sprintf("decimal(%d,%d)", c.prec, c.scale), nil
	case kindFloat32:
		return "real", nil
	case kindFloat64:
		return "float", nil
	case kindString:
		n := c.size * 2
		switch {
		case keyBytes > 0:
			n = capSize(keyBytes/2, n)
			if c.fixed && n == c.size*2 {
				return fmt.Sprintf("nchar(%d)", n), nil
			}
			return fmt.Sprintf("nvarchar(%d)", n), nil
		case c.size > 0 && n <= 4000 && c.fixed:
			return fmt.Sprintf("nchar(%d)", n), nil
		case c.size > 0 && n <= 4000:
			return fmt.Sprintf("nvarchar(%d)", n), nil
		}
		return "nvarchar(max)", nil
	case kindBytes:
		switch {
		case keyBytes > 0:
			n := capSize(keyBytes, c.size)
			if c.fixed && n == c.size {
				return fmt.Sprintf("binary(%d)", n), nil
			}
			return fmt.Sprintf("varbinary(%d)", n), nil
		case c.size > 0 && c.size <= 8000 && c.fixed:
			return fmt.Sprintf("binary(%d)", c.size), nil
		case c.size > 0 && c.size <= 8000:
			return fmt.Sprintf("varbinary(%d)", c.size), nil
		}
		return "varbinary(max)", nil
	case kindDate:
		return "date", nil
	case kindTime:
		return "time(7)", nil
	case kindTimestamp:
		return "datetime2(7)", nil
	case kindTimestampTZ:
		return "datetimeoffset(7)", nil
	case kindJSON:
		return "nvarchar(max)", nil
	}
	return "uniqueidentifier", nil
}

func sqliteType(c *column) string {
	switch c.kind {
	case kindBool:
		return "BOOLEAN"
	case kindInt16:
		return "SMALLINT"
	case kindInt32:
		return "INT"
	case kindInt64:
		return "INTEGER"
	case kindDecimal:
		switch {
		case c.prec == 0:
			return "DECIMAL TEXT"
		case c.prec > sqliteExactDigits:
			return fmt.Sprintf("DECIMAL TEXT(%d,%d)", c.prec, c.scale)
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", c.prec, c.scale)
	case kindFloat32:
		return "FLOAT4"
	case kindFloat64:
		return "DOUBLE"
	case kindString:
		switch {
		case c.size == 0:
			return "TEXT"
		case c.fixed:
			return fmt.Sprintf("CHAR(%d)", c.size)
		}
		return fmt.Sprintf("VARCHAR(%d)", c.size)
	case kindBytes:
		return "BLOB"
	case kindDate:
		return "DATE"
	case kindTime:
		return "TIME"
	case kindTimestamp:
		return "DATETIME"
	case kindTimestampTZ:
		return "TIMESTAMPTZ"
	case kindJSON:
		return "JSON"
	}
	return "UUID"
}
