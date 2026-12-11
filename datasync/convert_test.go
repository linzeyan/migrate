package datasync

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/internal/testdb"
)

// generic names a type that every engine has, spelled per family:
// PostgreSQL, MySQL, SQL Server, SQLite.
var generic = map[string]struct {
	kind  kind
	names [4]string
}{
	"bool":     {kindBool, [4]string{"boolean", "tinyint(1)", "bit", "BOOLEAN"}},
	"smallint": {kindInt16, [4]string{"smallint", "smallint", "smallint", "SMALLINT"}},
	"int":      {kindInt32, [4]string{"integer", "int", "int", "INT"}},
	"bigint":   {kindInt64, [4]string{"bigint", "bigint", "bigint", "BIGINT"}},
	"dec5_2":   {kindDecimal, [4]string{"numeric(5,2)", "decimal(5,2)", "decimal(5,2)", "DECIMAL(5,2)"}},
	"dec10_2":  {kindDecimal, [4]string{"numeric(10,2)", "decimal(10,2)", "decimal(10,2)", "DECIMAL(10,2)"}},
	"dec20_4":  {kindDecimal, [4]string{"numeric(20,4)", "decimal(20,4)", "decimal(20,4)", "DECIMAL TEXT(20,4)"}},
	"float4":   {kindFloat32, [4]string{"real", "float", "real", "FLOAT4"}},
	"float8":   {kindFloat64, [4]string{"double precision", "double", "float", "DOUBLE"}},
	"vc5":      {kindString, [4]string{"varchar(5)", "varchar(5)", "nvarchar(5)", "VARCHAR(5)"}},
	"vc20":     {kindString, [4]string{"varchar(20)", "varchar(20)", "nvarchar(20)", "VARCHAR(20)"}},
	"text":     {kindString, [4]string{"text", "longtext", "nvarchar(max)", "TEXT"}},
	"bytes10":  {kindBytes, [4]string{"bytea", "varbinary(10)", "varbinary(10)", "BLOB"}},
	"date":     {kindDate, [4]string{"date", "date", "date", "DATE"}},
	"ts":       {kindTimestamp, [4]string{"timestamp", "datetime(6)", "datetime2", "DATETIME"}},
	"json":     {kindJSON, [4]string{"jsonb", "json", "nvarchar(max)", "JSON"}},
	"uuid":     {kindUUID, [4]string{"uuid", "char(36)", "uniqueidentifier", "UUID"}},
}

func spell(g, family string) string {
	i := map[string]int{"postgres": 0, "mysql": 1, "sqlserver": 2, "sqlite": 3}[family]
	return generic[g].names[i]
}

// conversion is one requested type change: the source column's type and
// values, the target type, and what must happen. A case with refuse set
// fails before anything is copied; failOn lists the engines where one of
// the values must be found unfit (all engines when empty and fail is set).
type conversion struct {
	name     string
	from, to string
	vals     []any
	want     []any
	fail     string
	failOn   []string
	refuse   bool
	sources  []string
	toFamily []string
}

var conversions = []conversion{
	{name: "int_to_bigint", from: "int", to: "bigint", vals: []any{int64(1), int64(-2147483648)}},
	{name: "bigint_to_int", from: "bigint", to: "int", vals: []any{int64(1), int64(2147483647)}},
	{name: "bigint_to_int_overflow", from: "bigint", to: "int", vals: []any{int64(1), int64(2147483648)}, fail: "2147483648 does not fit in int32"},
	{name: "bigint_to_smallint_overflow", from: "bigint", to: "smallint", vals: []any{int64(-32769)}, fail: "does not fit in int16"},
	{name: "int_to_varchar", from: "int", to: "vc5", vals: []any{int64(12345), int64(-1234)}, want: []any{"12345", "-1234"}},
	{name: "int_to_varchar_too_long", from: "int", to: "vc5", vals: []any{int64(123456)}, fail: "more than", failOn: []string{"postgres", "mysql", "sqlserver"}, want: []any{"123456"}},
	{name: "varchar_to_int", from: "vc20", to: "int", vals: []any{"42", "-7", "0"}, want: []any{int64(42), int64(-7), int64(0)}},
	{name: "varchar_to_int_not_a_number", from: "vc20", to: "int", vals: []any{"42", "abc"}, fail: `"abc" is not a number`},
	{name: "varchar_to_int_with_a_space", from: "vc20", to: "int", vals: []any{" 42"}, fail: "is not a number"},
	{name: "varchar_to_int_fraction", from: "vc20", to: "int", vals: []any{"4.5"}, fail: "not a whole number"},
	{name: "varchar_narrowed", from: "vc20", to: "vc5", vals: []any{"hello", "中文字元五", ""}},
	{name: "varchar_narrowed_too_long", from: "vc20", to: "vc5", vals: []any{"hello!"}, fail: "more than", failOn: []string{"postgres", "mysql", "sqlserver"}},
	{name: "emoji_count_as_two_in_sql_server", from: "vc20", to: "vc5", vals: []any{"😀😀😀"}, fail: "is 6 characters", failOn: []string{"sqlserver"}},
	{name: "text_to_varchar", from: "text", to: "vc20", vals: []any{"short", strings.Repeat("x", 20)}},
	{name: "decimal_narrowed", from: "dec10_2", to: "dec5_2", vals: []any{"123.45", "-999.99", "0.01"}},
	{name: "decimal_narrowed_overflow", from: "dec10_2", to: "dec5_2", vals: []any{"1234.50"}, fail: "more than 3 integer digits", failOn: []string{"postgres", "mysql", "sqlserver"}},
	{name: "decimal_to_int", from: "dec10_2", to: "int", vals: []any{"42.00", "-3"}, want: []any{int64(42), int64(-3)}},
	{name: "decimal_to_int_fraction", from: "dec10_2", to: "int", vals: []any{"42.50"}, fail: "not a whole number"},
	{name: "decimal_to_double", from: "dec10_2", to: "float8", vals: []any{"0.10", "12345678.99"}, want: []any{0.1, 12345678.99}},
	{name: "double_to_decimal", from: "float8", to: "dec20_4", vals: []any{1.5, 0.1, -2.25}, want: []any{"1.5", "0.1", "-2.25"}},
	{name: "double_to_decimal_too_precise", from: "float8", to: "dec20_4", vals: []any{0.00001}, fail: "more than 4 decimal places", failOn: []string{"postgres", "mysql", "sqlserver"}},
	{name: "double_to_real", from: "float8", to: "float4", vals: []any{1.5, -0.25}},
	{name: "double_to_real_inexact", from: "float8", to: "float4", vals: []any{0.1}, fail: "32-bit float"},
	{name: "double_to_int", from: "float8", to: "int", vals: []any{3.0, -8.0}, want: []any{int64(3), int64(-8)}},
	{name: "double_to_int_fraction", from: "float8", to: "int", vals: []any{3.5}, fail: "not a whole number"},
	{name: "bool_to_int", from: "bool", to: "int", vals: []any{true, false}, want: []any{int64(1), int64(0)}},
	{name: "int_to_bool", from: "int", to: "bool", vals: []any{int64(0), int64(1)}, want: []any{false, true}},
	{name: "int_to_bool_two", from: "int", to: "bool", vals: []any{int64(2)}, fail: "not 0 or 1"},
	{name: "varchar_to_bool", from: "vc20", to: "bool", vals: []any{"true", "false", "1", "0"}, want: []any{true, false, true, false}},
	{name: "varchar_to_bool_maybe", from: "vc20", to: "bool", vals: []any{"maybe"}, fail: "not a boolean"},
	{name: "text_to_json", from: "text", to: "json", vals: []any{`{"a":[1,2]}`, `"s"`, `null`}, toFamily: []string{"postgres", "mysql", "sqlite"}},
	{name: "text_to_json_invalid", from: "text", to: "json", vals: []any{`{"a":}`}, fail: "is not JSON", toFamily: []string{"postgres", "mysql", "sqlite"}},
	{name: "int_to_json", from: "int", to: "json", vals: []any{int64(42)}, want: []any{"42"}, toFamily: []string{"postgres", "mysql", "sqlite"}},
	{name: "varchar_to_uuid", from: "text", to: "uuid", vals: []any{"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"}},
	{name: "varchar_to_uuid_invalid", from: "text", to: "uuid", vals: []any{"not-a-uuid"}, fail: "invalid UUID", failOn: []string{"postgres", "sqlserver", "sqlite"}},
	{name: "timestamp_to_date_midnight", from: "ts", to: "date", vals: []any{utc("2026-12-09 00:00:00")}, want: []any{utc("2026-12-09")}},
	{name: "timestamp_to_date_drops_time", from: "ts", to: "date", vals: []any{utc("2026-12-09 13:45:12")}, fail: "time of day a date would drop"},
	{name: "date_to_timestamp", from: "date", to: "ts", vals: []any{utc("2026-12-09"), utc("1999-01-01")}},
	{name: "varchar_to_date", from: "vc20", to: "date", vals: []any{"2026-12-09", "2024-02-29"}, want: []any{utc("2026-12-09"), utc("2024-02-29")}},
	{name: "varchar_to_date_invalid", from: "vc20", to: "date", vals: []any{"2026-13-01"}, fail: "is not a date"},
	{name: "varchar_to_date_words", from: "vc20", to: "date", vals: []any{"yesterday"}, fail: "is not a date"},
	{name: "bytes_to_text", from: "bytes10", to: "vc20", vals: []any{[]byte("hi"), []byte("中")}, want: []any{"hi", "中"}},
	{name: "bytes_to_text_not_utf8", from: "bytes10", to: "vc20", vals: []any{[]byte{0xff, 0xfe}}, fail: "not UTF-8"},
	{name: "text_to_bytes", from: "vc20", to: "bytes10", vals: []any{"hello"}, want: []any{[]byte("hello")}},
	{name: "text_to_bytes_too_long", from: "vc20", to: "bytes10", vals: []any{"hello world!"}, fail: "more than", failOn: []string{"mysql", "sqlserver"}, want: []any{[]byte("hello world!")}},
	{name: "bytes_to_int_never", from: "bytes10", to: "int", vals: []any{[]byte{1}}, refuse: true, fail: "can never become"},
	{name: "date_to_int_never", from: "date", to: "int", vals: []any{utc("2026-12-09")}, refuse: true, fail: "can never become"},
	{name: "json_to_date_never", from: "json", to: "date", vals: []any{`"2026-12-09"`}, refuse: true, fail: "can never become", sources: []string{"postgres", "mysql", "sqlite"}},
}

func TestCopyConvertsToTheTypesAskedFor(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		ctx := context.Background()
		sf, df := fam(src), fam(dst)
		for _, c := range conversions {
			if c.sources != nil && !slices.Contains(c.sources, src.Name) || c.toFamily != nil && !slices.Contains(c.toFamily, df) {
				continue
			}
			from := generic[c.from]
			exec(t, src, fmt.Sprintf(`CREATE TABLE %s (id int NOT NULL PRIMARY KEY, v %s)`, c.name, spell(c.from, sf)))
			for i, v := range c.vals {
				b, err := bind(sf, from.kind, v)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := src.DB.Exec(fmt.Sprintf(`INSERT INTO %s VALUES (%s, %s)`, c.name, placeholder(sf, 1), placeholder(sf, 2)), i+1, b); err != nil {
					t.Fatalf("%s: seed %v: %v", c.name, v, err)
				}
			}
		}
		for _, c := range conversions {
			if c.sources != nil && !slices.Contains(c.sources, src.Name) || c.toFamily != nil && !slices.Contains(c.toFamily, df) {
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				target := spell(c.to, df)
				err := Copy(ctx, Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect,
					Tables: []string{c.name}, Types: map[string]string{c.name + ".v": target}, Job: c.name})
				fails := c.fail != "" && (c.failOn == nil || slices.Contains(c.failOn, df))
				if fails {
					if err == nil || !strings.Contains(err.Error(), c.fail) {
						t.Fatalf("converting %s to %s must be refused with %q, got %v", c.from, target, c.fail, err)
					}
					if !c.refuse && !strings.Contains(err.Error(), c.name+".v to "+target+", row id=") {
						t.Fatalf("the error must name the row: %v", err)
					}
					if ok, _ := tryRead(dst, c.name); ok {
						t.Fatal("nothing may be created when a conversion is refused")
					}
					return
				}
				if err != nil {
					t.Fatalf("converting %s to %s: %v", c.from, target, err)
				}
				want := c.want
				if want == nil {
					want = c.vals
				}
				rows := make([]map[string]any, len(want))
				for i, w := range want {
					rows[i] = map[string]any{"id": int64(i + 1), "v": w}
				}
				checkRows(t, dst, c.name, map[string]kind{"id": kindInt32, "v": generic[c.to].kind}, rows)
				ctxConn, err := open(ctx, dst.DB, dst.Dialect)
				if err != nil {
					t.Fatal(err)
				}
				defer ctxConn.conn.Close()
				native, err := inspect(ctx, ctxConn.conn, df, false, nil)
				if err != nil {
					t.Fatal(err)
				}
				want2, err := targetColumn(df, target)
				if err != nil {
					t.Fatal(err)
				}
				for _, nt := range native {
					if nt.name != c.name {
						continue
					}
					got := nt.col("v")
					if dst.Name == "mariadb" && want2.kind == kindJSON {
						continue
					}
					if got.kind != want2.kind || got.size != want2.size || got.prec != want2.prec || got.scale != want2.scale {
						t.Errorf("the target column is %s, want %s", got.native, target)
					}
				}
			})
		}
	})
}

func TestCopyRejectsBadTypeRequests(t *testing.T) {
	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "postgres")
	exec(t, src, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	for spec, want := range map[string]string{
		"t.nope=int":        "no such table.column",
		"nope.v=int":        "no such table.column",
		"t.v=nosuchtype":    "type nosuchtype is not supported",
		"t.v=integer[]":     "arrays cannot be a conversion target",
		"t.v=int4range":     "type int4range is not supported",
		"t.v=numeric(10,2)": "",
	} {
		col, typ, _ := strings.Cut(spec, "=")
		err := Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
			TargetDialect: dst.Dialect, Types: map[string]string{col: typ}, Job: strings.ReplaceAll(spec, "=", "_")})
		if want == "" {
			if err != nil {
				t.Errorf("%s: %v", spec, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: want %q, got %v", spec, want, err)
		}
	}
}

func TestSQLiteDecimalKeepsItsDigits(t *testing.T) {
	src, dst := testdb.Open(t, "postgres"), testdb.Open(t, "sqlite")
	exec(t, src, `CREATE TABLE money (id int PRIMARY KEY, v numeric(30,4))`,
		`INSERT INTO money VALUES (1, 12345678901234.5678)`)
	run := func(typ string) error {
		return Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
			TargetDialect: dst.Dialect, Types: map[string]string{"money.v": typ}})
	}
	if err := run("DECIMAL(20,4)"); err == nil || !strings.Contains(err.Error(), "DECIMAL TEXT") {
		t.Fatalf("an 18-digit value in a REAL-backed SQLite decimal would be rounded: %v", err)
	}
	if err := run("DECIMAL TEXT(20,4)"); err != nil {
		t.Fatal(err)
	}
	checkRows(t, dst, "money", map[string]kind{"v": kindDecimal}, []map[string]any{{"v": "12345678901234.5678"}})
}

func TestCopyRefusesCharactersATargetColumnCannotStore(t *testing.T) {
	for _, d := range []string{"sqlserver", "mysql", "mariadb"} {
		t.Run("postgres_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "postgres"), testdb.Open(t, d)
			exec(t, src, `CREATE TABLE notes (id int PRIMARY KEY, v text)`, `INSERT INTO notes VALUES (1, 'café'), (2, '中文')`)
			latin := "varchar(20) CHARACTER SET latin1"
			if d == "sqlserver" {
				latin = "varchar(20)"
			}
			exec(t, dst, `CREATE TABLE notes (id int NOT NULL PRIMARY KEY, v `+latin+`)`)
			err := copyAll(t, src, dst, 10)
			if err == nil {
				t.Fatal("中文 cannot be stored in a Latin-1 column; the copy must stop")
			}
			if d == "sqlserver" && !strings.Contains(err.Error(), "code page 1252") {
				t.Fatalf("SQL Server would store ?? silently, so sync must say why: %v", err)
			}
			exec(t, src, `DELETE FROM notes WHERE id = 2`)
			if err := copyAll(t, src, dst, 10); err != nil {
				t.Fatalf("café fits Latin-1: %v", err)
			}
			checkRows(t, dst, "notes", map[string]kind{"v": kindString}, []map[string]any{{"v": "café"}})
		})
	}
}

func TestSQLServerTypeRequestTakesIntegerSynonym(t *testing.T) {
	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "sqlserver")
	exec(t, src, `CREATE TABLE syn (id INTEGER PRIMARY KEY, v BIGINT)`)
	exec(t, src, `INSERT INTO syn VALUES (1, 7)`)
	err := Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
		TargetDialect: dst.Dialect, Types: map[string]string{"syn.v": "integer"}, Job: "syn"})
	if err != nil {
		t.Fatalf("integer is how T-SQL also spells int: %v", err)
	}
}
