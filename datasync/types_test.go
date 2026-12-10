package datasync

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate/internal/testdb"
)

// typeCol is one column of the shared test table: its kind and the type
// each engine family declares it with.
type typeCol struct {
	name                 string
	kind                 kind
	pg, my, ms, sqliteTy string
}

func (c typeCol) native(family string) string {
	switch family {
	case "postgres":
		return c.pg
	case "mysql":
		return c.my
	case "sqlserver":
		return c.ms
	}
	return c.sqliteTy
}

var typeCols = []typeCol{
	{"id", kindInt64, "bigint", "bigint", "bigint", "INTEGER"},
	{"b", kindBool, "boolean", "tinyint(1)", "bit", "BOOLEAN"},
	{"i16", kindInt16, "smallint", "smallint", "smallint", "SMALLINT"},
	{"i32", kindInt32, "integer", "int", "int", "INT"},
	{"i64", kindInt64, "bigint", "bigint", "bigint", "BIGINT"},
	{"dec", kindDecimal, "numeric(10,2)", "decimal(10,2)", "decimal(10,2)", "DECIMAL(10,2)"},
	{"dec38", kindDecimal, "numeric(38,10)", "decimal(38,10)", "decimal(38,10)", "DECIMAL TEXT(38,10)"},
	{"f32", kindFloat32, "real", "float", "real", "FLOAT4"},
	{"f64", kindFloat64, "double precision", "double", "float", "DOUBLE"},
	{"ch4", kindString, "char(4)", "char(4)", "nchar(4)", "CHAR(4)"},
	{"vc1", kindString, "varchar(1)", "varchar(1)", "nvarchar(1)", "VARCHAR(1)"},
	{"vc10", kindString, "varchar(10)", "varchar(10)", "nvarchar(10)", "VARCHAR(10)"},
	{"vc255", kindString, "varchar(255)", "varchar(255)", "nvarchar(255)", "VARCHAR(255)"},
	{"vc1000", kindString, "varchar(1000)", "varchar(1000)", "nvarchar(1000)", "VARCHAR(1000)"},
	{"vc4000", kindString, "varchar(4000)", "varchar(4000)", "nvarchar(4000)", "VARCHAR(4000)"},
	{"txt", kindString, "text", "longtext", "nvarchar(max)", "TEXT"},
	{"bin16", kindBytes, "bytea", "varbinary(16)", "varbinary(16)", "BLOB"},
	{"blob", kindBytes, "bytea", "longblob", "varbinary(max)", "BLOB"},
	{"d", kindDate, "date", "date", "date", "DATE"},
	{"tm", kindTime, "time(6)", "time(6)", "time(6)", "TIME"},
	{"ts", kindTimestamp, "timestamp(6)", "datetime(6)", "datetime2(6)", "DATETIME"},
	{"tstz", kindTimestampTZ, "timestamptz(6)", "timestamp(6) NULL", "datetimeoffset(6)", "TIMESTAMPTZ"},
	{"js", kindJSON, "jsonb", "json", "nvarchar(max)", "JSON"},
	{"u", kindUUID, "uuid", "char(36)", "uniqueidentifier", "UUID"},
}

func utc(s string) time.Time {
	for _, l := range []string{"2006-01-02T15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999", "2006-01-02"} {
		if t, err := time.Parse(l, s); err == nil {
			return t
		}
	}
	panic(s)
}

func seq(n int, f func(i int) byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = f(i)
	}
	return b
}

func deepJSON(depth int) string {
	return strings.Repeat(`{"a":`, depth) + `"bottom"` + strings.Repeat(`}`, depth)
}

func wideJSON(n int) string {
	var b strings.Builder
	b.WriteString(`{"items":[`)
	for i := range n {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"id":%d,"name":"item %d 項目","tags":["x","y"],"price":%d.%02d,"ok":%t}`, i, i, i, i%100, i%2 == 0)
	}
	b.WriteString(`]}`)
	return b.String()
}

// typeRows cover each kind's range, lengths and formats: typical values, NULL,
// minimums, maximums, empties, special characters, large values and JSON of
// every shape. Values must fit every engine's own type in typeCols.
func typeRows() []map[string]any {
	big := strings.Repeat("繁體中文 mixed ASCII 😀 ", 1<<15)
	return []map[string]any{
		{"id": int64(1), "b": true, "i16": int64(123), "i32": int64(123456), "i64": int64(1234567890123),
			"dec": "19.99", "dec38": "1234567890.0123456789", "f32": float64(float32(1.5)), "f64": 3.141592653589793,
			"ch4": "ab", "vc1": "x", "vc10": "hello", "vc255": "The quick brown fox",
			"vc1000": strings.Repeat("abc", 333) + "d", "vc4000": strings.Repeat("x", 4000), "txt": "plain text\nwith a newline",
			"bin16": seq(16, func(i int) byte { return byte(i) }), "blob": []byte("blob"),
			"d": utc("2026-12-09"), "tm": "13:45:12.123456", "ts": utc("2026-12-09 13:45:12.123456"),
			"tstz": utc("2026-12-09T13:45:12.123456+08:00"), "js": `{"a":1,"b":[true,false,null],"c":{"d":"e"}}`,
			"u": "123e4567-e89b-12d3-a456-426614174000"},
		{"id": int64(2)},
		{"id": int64(3), "b": false, "i16": int64(math.MinInt16), "i32": int64(math.MinInt32), "i64": int64(math.MinInt64),
			"dec": "-99999999.99", "dec38": "-9999999999999999999999999999.9999999999",
			"f32": float64(-math.MaxFloat32), "f64": -math.MaxFloat64,
			"ch4": "", "vc1": "", "vc10": "", "vc255": "", "vc1000": "", "vc4000": "", "txt": "",
			"bin16": []byte{}, "blob": []byte{}, "d": utc("1000-01-01"), "tm": "00:00:00",
			"ts": utc("1000-01-01 00:00:00"), "tstz": utc("1970-01-01T00:00:01Z"), "js": `{}`,
			"u": "00000000-0000-0000-0000-000000000000"},
		{"id": int64(4), "b": true, "i16": int64(math.MaxInt16), "i32": int64(math.MaxInt32), "i64": int64(math.MaxInt64),
			"dec": "99999999.99", "dec38": "9999999999999999999999999999.9999999999",
			"f32": float64(math.MaxFloat32), "f64": math.MaxFloat64,
			"ch4": "abcd", "vc1": "中", "vc10": "😀😀😀😀😀", "vc255": strings.Repeat("é", 255),
			"vc1000": strings.Repeat("字", 1000), "vc4000": strings.Repeat("字", 4000), "txt": big,
			"bin16": seq(16, func(int) byte { return 0xff }), "blob": seq(1<<20, func(i int) byte { return byte(i * 7) }),
			"d": utc("9999-12-31"), "tm": "23:59:59.999999", "ts": utc("9999-12-31 23:59:59.999999"),
			"tstz": utc("2038-01-19T03:14:07.999999Z"), "js": wideJSON(1500),
			"u": "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		{"id": int64(5), "b": false, "i16": int64(0), "i32": int64(-1), "i64": int64(1),
			"dec": "0.01", "dec38": "0.0000000001", "f32": float64(float32(1.1754944e-38)), "f64": 2.2250738585072014e-308,
			"ch4": "a b", "vc1": " ", "vc10": "é ñ", "vc255": `It's "quoted" \ back\slash; -- not a comment /* */ %_ ?`,
			"vc1000": "<script>alert('x')</script>\x01\x1f", "txt": "tab\tcr\r\nline separator nbsp end",
			"bin16": []byte{0, 0, 0}, "blob": []byte{0},
			"d": utc("2024-02-29"), "tm": "12:00:00.5", "ts": utc("1969-12-31 23:59:59.999999"),
			"tstz": utc("2000-02-29T12:00:00-05:30"), "js": `[1,"two",3.5,-4e-2,{"k":[]}]`,
			"u": "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"},
		{"id": int64(6), "js": `"just a string"`},
		{"id": int64(7), "js": `42`},
		{"id": int64(8), "js": `null`},
		{"id": int64(9), "js": deepJSON(31)},
		{"id": int64(10), "js": `{"中文":"值","emoji":"😀","esc":"\"\\\/\b\f\n\r\t\u0001","big":9007199254740993,"neg":-1.5e-7,"zero":0,"empty_obj":{},"empty_arr":[],"nested":[[[]]]}`},
	}
}

func createTypes(t *testing.T, tg testdb.Target) {
	t.Helper()
	f := fam(tg)
	var cols []string
	for _, c := range typeCols {
		cols = append(cols, quoteIdent(f, c.name)+" "+c.native(f))
	}
	exec(t, tg, "CREATE TABLE types ("+strings.Join(cols, ", ")+", PRIMARY KEY (id))")
	insertTypeRows(t, tg, typeRows())
}

// insertTypeRows writes rows to the types table, each column as typeCols
// declares it.
func insertTypeRows(t *testing.T, tg testdb.Target, rows []map[string]any) {
	t.Helper()
	f := fam(tg)
	names := make([]string, len(typeCols))
	ph := make([]string, len(typeCols))
	for i, c := range typeCols {
		names[i], ph[i] = quoteIdent(f, c.name), placeholder(f, i+1)
	}
	ins := "INSERT INTO types (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(ph, ", ") + ")"
	for _, r := range rows {
		args := make([]any, len(typeCols))
		for i, c := range typeCols {
			v, err := bind(f, c.kind, r[c.name])
			if err != nil {
				t.Fatal(err)
			}
			if v == nil && c.kind == kindBytes {
				v = []byte(nil)
			}
			args[i] = v
		}
		if _, err := tg.DB.Exec(ins, args...); err != nil {
			t.Fatalf("seed row %v on %s: %v", r["id"], tg.Name, err)
		}
	}
}

// kindOnTarget is the kind a column reads back as from the table sync
// created, when that differs from the source's kind: types an engine lacks.
func kindOnTarget(src, dst string, c typeCol) kind {
	isMy := func(e string) bool { return e == "mysql" || e == "mariadb" }
	either := func(e string) bool { return src == e || dst == e }
	switch {
	case c.kind == kindJSON && (either("sqlserver") || either("mariadb")):
		return kindString
	case c.kind == kindUUID && (isMy(src) || isMy(dst)):
		return kindString
	case c.kind == kindTimestampTZ && isMy(dst) && !isMy(src):
		return kindTimestamp
	}
	return c.kind
}

func TestCopyEveryTypeBetweenEveryPair(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		createTypes(t, src)
		if err := copyAll(t, src, dst, 3); err != nil {
			t.Fatal(err)
		}
		kinds := map[string]kind{}
		for _, c := range typeCols {
			kinds[c.name] = c.kind
		}
		tbl := checkRows(t, dst, "types", kinds, typeRows())
		checks, err := Verify(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect, Batch: 2})
		if err != nil || len(checks) != 1 || !checks[0].OK() {
			t.Fatalf("Verify after the copy: %+v %v", checks, err)
		}
		back := testdb.Open(t, src.Name)
		if err := copyAll(t, dst, back, 3); err != nil {
			t.Fatalf("copying back to %s: %v", src.Name, err)
		}
		checkRows(t, back, "types", kinds, typeRows())
		for _, c := range typeCols {
			got := tbl.col(c.name)
			if wantKind := kindOnTarget(src.Name, dst.Name, c); got.kind != wantKind {
				t.Errorf("%s is %s (%s) on %s, want %s", c.name, got.kind, got.native, dst.Name, wantKind)
			}
		}
	})
}
