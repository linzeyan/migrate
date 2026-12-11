package datasync

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/internal/testdb"
)

// exotic is a table using types only one engine family has, copied to every
// engine. want holds the canonical values in id order; native, the column
// types a target of the same family must keep.
type exotic struct {
	sources []string
	setup   []string
	table   string
	kinds   map[string]kind
	want    []map[string]any
	native  map[string]string
}

var exotics = []exotic{
	{
		sources: []string{"postgres"},
		setup: []string{
			`CREATE TYPE mood AS ENUM ('happy', 'sad')`,
			`CREATE TABLE pgx (id int PRIMARY KEY, arr int[], tarr text[], mood mood, iv interval, ip inet,
				num numeric, mon money, emoji varchar(3), jb jsonb, ttz time with time zone, bits bit varying(8))`,
			`INSERT INTO pgx VALUES
				(1, '{1,2,3}', '{"a b","c,d",NULL}', 'happy', '1 day 02:03:04', '192.168.0.1/24',
				 12345678901234567890.123456789, '12.34', '😀😀😀', '{"k":[1,{"x":null}]}', '13:45:12+08', B'101'),
				(2, '{}', '{}', 'sad', '-1 mons', '::1', -0.5, '-1.00', '', '[]', '00:00:00-05:30', B''),
				(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
		},
		table: "pgx",
		kinds: map[string]kind{"arr": kindJSON, "tarr": kindJSON, "mood": kindString, "iv": kindString, "ip": kindString,
			"num": kindDecimal, "mon": kindDecimal, "emoji": kindString, "jb": kindJSON, "ttz": kindString, "bits": kindString},
		want: []map[string]any{
			{"arr": "[1,2,3]", "tarr": `["a b","c,d",null]`, "mood": "happy", "iv": "1 day 02:03:04", "ip": "192.168.0.1/24",
				"num": "12345678901234567890.123456789", "mon": "12.34", "emoji": "😀😀😀", "jb": `{"k":[1,{"x":null}]}`,
				"ttz": "13:45:12+08", "bits": "101"},
			{"arr": "[]", "tarr": "[]", "mood": "sad", "iv": "-1 mons", "ip": "::1/128", "num": "-0.5", "mon": "-1.00",
				"emoji": "", "jb": "[]", "ttz": "00:00:00-05:30", "bits": ""},
			{},
		},
		native: map[string]string{"arr": "integer[]", "tarr": "text[]", "iv": "interval", "ip": "inet", "num": "numeric",
			"mon": "money", "ttz": "time with time zone", "bits": "bit varying(8)"},
	},
	{
		sources: []string{"mysql", "mariadb"},
		setup: []string{
			`CREATE TABLE myx (id int PRIMARY KEY, ubig bigint unsigned, utiny tinyint unsigned, uint int unsigned,
				med mediumint, yr year, bit1 bit(1), bit8 bit(8), en enum('x','y'), st set('a','b','c'),
				ts timestamp(6) NULL, tt tinytext, mt mediumtext, bn binary(4), tb tinyblob)`,
			`INSERT INTO myx VALUES
				(1, 18446744073709551615, 255, 4294967295, -8388608, 2026, b'1', b'10100101', 'y', 'a,c',
				 '2026-12-09 13:45:12.123456', 'tiny', 'medium 中文', 'ab', x'00ff'),
				(2, 0, 0, 0, 8388607, 1901, b'0', b'0', 'x', '', '1970-01-01 00:00:01', '', '', x'00000000', x''),
				(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
		},
		table: "myx",
		kinds: map[string]kind{"ubig": kindDecimal, "utiny": kindInt16, "uint": kindInt64, "med": kindInt32, "yr": kindInt16,
			"bit1": kindBool, "bit8": kindBytes, "en": kindString, "st": kindString, "ts": kindTimestampTZ,
			"tt": kindString, "mt": kindString, "bn": kindBytes, "tb": kindBytes},
		want: []map[string]any{
			{"ubig": "18446744073709551615", "utiny": int64(255), "uint": int64(4294967295), "med": int64(-8388608),
				"yr": int64(2026), "bit1": true, "bit8": []byte{0xa5}, "en": "y", "st": "a,c",
				"ts": utc("2026-12-09T13:45:12.123456Z"), "tt": "tiny", "mt": "medium 中文", "bn": []byte("ab\x00\x00"),
				"tb": []byte{0, 0xff}},
			{"ubig": "0", "utiny": int64(0), "uint": int64(0), "med": int64(8388607), "yr": int64(1901), "bit1": false,
				"bit8": []byte{0}, "en": "x", "st": "", "ts": utc("1970-01-01T00:00:01Z"), "tt": "", "mt": "",
				"bn": []byte{0, 0, 0, 0}, "tb": []byte{}},
			{},
		},
		native: map[string]string{"ubig": "bigint unsigned", "utiny": "tinyint unsigned", "en": "enum('x','y')",
			"st": "set('a','b','c')", "yr": "year", "bit8": "bit(8)"},
	},
	{
		sources: []string{"sqlserver"},
		setup: []string{
			`CREATE TABLE msx (id int PRIMARY KEY, mon money, smon smallmoney, dto datetimeoffset(7), dt datetime,
				sdt smalldatetime, f24 float(24), tiny tinyint, x xml, g uniqueidentifier, nt ntext, nc nchar(3),
				vmax varchar(max), dt2 datetime2(7))`,
			`INSERT INTO msx VALUES
				(1, 922337203685477.5807, 214748.3647, '2026-12-09 13:45:12.1234567 +08:00', '2026-12-09 13:45:12.997',
				 '2026-12-09 13:45:00', 1.5, 255, '<a b="1">t</a>', 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11',
				 N'ntext 中文', N'中文', 'ascii max', '2026-12-09 13:45:12.1234567'),
				(2, -922337203685477.5808, -214748.3648, '1900-01-01 00:00:00 -05:00', '1753-01-01 00:00:00',
				 '1900-01-01 00:00', -1.5, 0, '<r/>', '00000000-0000-0000-0000-000000000000', N'', N'', '',
				 '1000-01-01 00:00:00'),
				(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
		},
		table: "msx",
		kinds: map[string]kind{"mon": kindDecimal, "smon": kindDecimal, "dto": kindTimestampTZ, "dt": kindTimestamp,
			"sdt": kindTimestamp, "f24": kindFloat32, "tiny": kindInt16, "x": kindString, "g": kindUUID, "nt": kindString,
			"nc": kindString, "vmax": kindString, "dt2": kindTimestamp},
		want: []map[string]any{
			{"mon": "922337203685477.5807", "smon": "214748.3647", "dto": utc("2026-12-09T05:45:12.1234567Z"),
				"dt": utc("2026-12-09 13:45:12.997"), "sdt": utc("2026-12-09 13:45:00"), "f24": 1.5, "tiny": int64(255),
				"x": `<a b="1">t</a>`, "g": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "nt": "ntext 中文", "nc": "中文",
				"vmax": "ascii max", "dt2": utc("2026-12-09 13:45:12.1234567")},
			{"mon": "-922337203685477.5808", "smon": "-214748.3648", "dto": utc("1900-01-01T05:00:00Z"),
				"dt": utc("1753-01-01 00:00:00"), "sdt": utc("1900-01-01 00:00:00"), "f24": -1.5, "tiny": int64(0),
				"x": "<r/>", "g": "00000000-0000-0000-0000-000000000000", "nt": "", "nc": "", "vmax": "",
				"dt2": utc("1000-01-01 00:00:00")},
			{},
		},
		native: map[string]string{"mon": "money", "x": "xml", "g": "uniqueidentifier", "dto": "datetimeoffset(7)", "nt": "ntext"},
	},
	{
		sources: []string{"sqlite"},
		setup: []string{
			`CREATE TABLE slx (id INTEGER PRIMARY KEY, untyped, num NUMERIC, vc VARCHAR(10), dt DATETIME, flag BOOLEAN,
				t TEXT, big INTEGER, r REAL, bl BLOB)`,
			`INSERT INTO slx VALUES
				(1, 'hello', 12.5, 'ten chars!', '2026-12-09T13:45:12Z', 1, 42, 9223372036854775807, 0.1, x'00ff'),
				(2, 42, '1e3', '', '2026-12-09 13:45:12.5', 0, 'text', -9223372036854775808, -1.25, x''),
				(3, NULL, '0.000001', '中文', '2026-12-09', 'true', NULL, 0, 1e300, NULL)`,
		},
		table: "slx",
		kinds: map[string]kind{"untyped": kindString, "num": kindDecimal, "vc": kindString, "dt": kindTimestamp,
			"flag": kindBool, "t": kindString, "big": kindInt64, "r": kindFloat64, "bl": kindBytes},
		want: []map[string]any{
			{"untyped": "hello", "num": "12.5", "vc": "ten chars!", "dt": utc("2026-12-09 13:45:12"), "flag": true,
				"t": "42", "big": int64(math.MaxInt64), "r": 0.1, "bl": []byte{0, 0xff}},
			{"untyped": "42", "num": "1000", "vc": "", "dt": utc("2026-12-09 13:45:12.5"), "flag": false,
				"t": "text", "big": int64(math.MinInt64), "r": -1.25, "bl": []byte{}},
			{"num": "0.000001", "vc": "中文", "dt": utc("2026-12-09"), "flag": true, "big": int64(0), "r": 1e300},
		},
	},
}

func TestCopyEngineSpecificTypesToEveryEngine(t *testing.T) {
	for _, x := range exotics {
		for _, s := range x.sources {
			for _, d := range engines {
				t.Run(s+"_to_"+d, func(t *testing.T) {
					src, dst := testdb.Open(t, s), testdb.Open(t, d)
					exec(t, src, x.setup...)
					if err := copyAll(t, src, dst, 2); err != nil {
						t.Fatal(err)
					}
					checkRows(t, dst, x.table, x.kinds, x.want)
					if fam(src) != fam(dst) {
						return
					}
					ctx := context.Background()
					e, err := open(ctx, dst.DB, dst.Dialect)
					if err != nil {
						t.Fatal(err)
					}
					defer e.conn.Close()
					tables, err := inspect(ctx, e.conn, e.family, false, nil)
					if err != nil {
						t.Fatal(err)
					}
					tbl := tables[slices.IndexFunc(tables, func(tb *table) bool { return tb.name == x.table })]
					for col, want := range x.native {
						if s == "mysql" && d == "mariadb" || s == "mariadb" && d == "mysql" {
							break
						}
						got := tbl.col(col).native
						if !strings.Contains(want, "(") {
							got = parseType(got).base
						}
						if !strings.EqualFold(got, want) {
							t.Errorf("%s keeps its type on the same engine: got %s, want %s", col, got, want)
						}
					}
				})
			}
		}
	}
}

// keyedRows reads name on tg into a map from its key columns, joined by "|".
func keyedRows(t *testing.T, tg testdb.Target, name string, key ...string) map[string]map[string]any {
	t.Helper()
	_, rows := readTable(t, tg, name)
	out := map[string]map[string]any{}
	for _, r := range rows {
		var parts []string
		for _, k := range key {
			parts = append(parts, strings.ToLower(fmt.Sprint(r[k])))
		}
		out[strings.Join(parts, "|")] = r
	}
	return out
}

func TestCopyPagesThroughCompositeAndUUIDKeys(t *testing.T) {
	uuidType := map[string]string{"postgres": "uuid", "mysql": "char(36)", "sqlserver": "uniqueidentifier", "sqlite": "UUID"}
	strType := map[string]string{"postgres": "varchar(20)", "mysql": "varchar(20)", "sqlserver": "nvarchar(20)", "sqlite": "VARCHAR(20)"}
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		f := fam(src)
		exec(t, src,
			`CREATE TABLE orders (tenant `+strType[f]+` NOT NULL, seq int NOT NULL, note `+strType[f]+`, PRIMARY KEY (tenant, seq))`,
			`CREATE TABLE docs (id `+uuidType[f]+` NOT NULL PRIMARY KEY, body `+strType[f]+`)`)
		n := ""
		if f == "sqlserver" {
			n = "N"
		}
		for _, tenant := range []string{"acme", "beta", "中文", "zz", "Ω"} {
			for i := 1; i <= 5; i++ {
				exec(t, src, fmt.Sprintf(`INSERT INTO orders VALUES (%s'%s', %d, %s'%s #%d')`, n, tenant, i, n, tenant, i))
			}
		}
		ids := []string{"00000000-0000-0000-0000-000000000001", "10000000-0000-0000-0000-000000000000",
			"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "ffffffff-ffff-ffff-ffff-ffffffffffff",
			"00000000-0000-0000-0000-000000000100", "00000001-0000-0000-0000-000000000000",
			"7c9e6679-7425-40de-944b-e07fc1f90ae7"}
		for i, id := range ids {
			exec(t, src, fmt.Sprintf(`INSERT INTO docs VALUES ('%s', 'doc %d')`, id, i))
		}
		if err := copyAll(t, src, dst, 3); err != nil {
			t.Fatal(err)
		}
		got := keyedRows(t, dst, "orders", "tenant", "seq")
		want := keyedRows(t, src, "orders", "tenant", "seq")
		if len(got) != 25 || len(want) != 25 {
			t.Fatalf("orders: %d rows on the target, %d on the source, want 25", len(got), len(want))
		}
		for k, w := range want {
			if g, ok := got[k]; !ok || g["note"] != w["note"] {
				t.Errorf("orders %s: got %v, want %v", k, g, w)
			}
		}
		gotDocs := keyedRows(t, dst, "docs", "id")
		if len(gotDocs) != len(ids) {
			t.Fatalf("docs: %d rows on the target, want %d", len(gotDocs), len(ids))
		}
		for i, id := range ids {
			if r, ok := gotDocs[id]; !ok || r["body"] != fmt.Sprintf("doc %d", i) {
				t.Errorf("docs %s: got %v", id, r)
			}
		}
	})
}

func TestCopyKeepsKeysThatDifferOnlyInCase(t *testing.T) {
	for _, d := range engines {
		t.Run("postgres_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "postgres"), testdb.Open(t, d)
			exec(t, src, `CREATE TABLE pgcase (k varchar(10) PRIMARY KEY, v int)`,
				`INSERT INTO pgcase VALUES ('a', 1), ('A', 2), ('ä', 3), ('Ä', 4), ('b', 5), ('ss', 6), ('ß', 7)`)
			if err := copyAll(t, src, dst, 2); err != nil {
				t.Fatal(err)
			}
			_, rows := readTable(t, dst, "pgcase")
			got := map[string]int64{}
			for _, r := range rows {
				got[r["k"].(string)] = r["v"].(int64)
			}
			want := map[string]int64{"a": 1, "A": 2, "ä": 3, "Ä": 4, "b": 5, "ss": 6, "ß": 7}
			if len(got) != len(want) {
				t.Fatalf("keys equal under a case-insensitive collation were merged: %v", got)
			}
			for k, v := range want {
				if got[k] != v {
					t.Errorf("%q: got %d, want %d", k, got[k], v)
				}
			}
		})
	}
}

func TestCopyFailsLoudlyOnValuesATargetCannotHold(t *testing.T) {
	cases := []struct {
		name, ddl, insert string
		fails             []string
		errHas            string
	}{
		{"nan", `CREATE TABLE nan (id int PRIMARY KEY, f double precision)`, `INSERT INTO nan VALUES (1, 'NaN')`,
			[]string{"sqlite", "mysql", "mariadb", "sqlserver"}, "NaN"},
		{"inf", `CREATE TABLE inf (id int PRIMARY KEY, f double precision)`, `INSERT INTO inf VALUES (1, 'Infinity')`,
			[]string{"mysql", "mariadb", "sqlserver"}, "Inf"},
		{"wide", `CREATE TABLE wide (id int PRIMARY KEY, n numeric(50,10))`, `INSERT INTO wide VALUES (1, 1.5)`,
			[]string{"sqlserver"}, "decimal(38)"},
		{"deep", `CREATE TABLE deep (id int PRIMARY KEY, j jsonb)`,
			`INSERT INTO deep VALUES (1, '` + deepJSON(32) + `')`, []string{"mariadb"}, "CONSTRAINT"},
		{"toolong", `CREATE TABLE toolong (id int PRIMARY KEY, n numeric)`,
			`INSERT INTO toolong VALUES (1, 123456789012345678901234567890)`, []string{"sqlserver"}, "more than 28 integer digits"},
	}
	for _, c := range cases {
		for _, d := range engines {
			t.Run(c.name+"_to_"+d, func(t *testing.T) {
				src, dst := testdb.Open(t, "postgres"), testdb.Open(t, d)
				exec(t, src, c.ddl, c.insert)
				err := copyAll(t, src, dst, 10)
				if !slices.Contains(c.fails, d) {
					if err != nil {
						t.Fatalf("want success, got %v", err)
					}
					_, rows := readTable(t, dst, c.name)
					if len(rows) != 1 {
						t.Fatalf("%d rows", len(rows))
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), c.errHas) {
					t.Fatalf("want an error mentioning %q, got %v", c.errHas, err)
				}
				if _, rows := tryRead(dst, c.name); len(rows) != 0 {
					t.Fatalf("the failed page must not be committed: %d rows", len(rows))
				}
			})
		}
	}
}

func tryRead(tg testdb.Target, name string) (bool, []any) {
	var n int
	if err := tg.DB.QueryRow(`SELECT COUNT(*) FROM ` + quoteIdent(fam(tg), name)).Scan(&n); err != nil {
		return false, nil
	}
	return true, make([]any, n)
}

func TestCopyRefusesWhatItCannotCopy(t *testing.T) {
	src, dst := testdb.Open(t, "postgres"), testdb.Open(t, "sqlite")
	exec(t, src,
		`CREATE TABLE nokey (a int)`,
		`CREATE TABLE rng (id int PRIMARY KEY, r int4range)`,
		`CREATE TABLE ok (id int PRIMARY KEY)`,
		`INSERT INTO ok VALUES (1)`)
	err := copyAll(t, src, dst, 10)
	if err == nil || !strings.Contains(err.Error(), "nokey: no primary key") || !strings.Contains(err.Error(), "rng.r: type int4range is not supported") {
		t.Fatalf("every problem must be listed before anything is copied: %v", err)
	}
	if ok, _ := tryRead(dst, "ok"); ok {
		t.Fatal("nothing may be created when the copy is refused")
	}
	if err := copyAll(t, src, dst, 10, "ok"); err != nil {
		t.Fatalf("--tables leaves the problem tables out: %v", err)
	}
	if err := copyAll(t, src, dst, 10, "missing"); err == nil || !strings.Contains(err.Error(), `no table "missing"`) {
		t.Fatalf("an unknown table is an error: %v", err)
	}

	lite := testdb.Open(t, "sqlite")
	exec(t, lite, `CREATE TABLE ev (at DATETIME PRIMARY KEY)`)
	if err := copyAll(t, lite, testdb.Open(t, "sqlite"), 10); err == nil || !strings.Contains(err.Error(), "ev.at") {
		t.Fatalf("a SQLite time key cannot be paged reliably: %v", err)
	}
}

func TestCopyChecksAnExistingTargetTable(t *testing.T) {
	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "sqlite")
	exec(t, src, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)`, `INSERT INTO users VALUES (1, 'a', 'b')`)
	exec(t, dst, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)`)
	if err := copyAll(t, src, dst, 10); err == nil || !strings.Contains(err.Error(), "has no column email") {
		t.Fatalf("a target table missing a column must stop the copy: %v", err)
	}
	exec(t, dst, `ALTER TABLE users ADD COLUMN email TEXT`, `ALTER TABLE users ADD COLUMN extra TEXT DEFAULT 'kept'`)
	if err := copyAll(t, src, dst, 10); err != nil {
		t.Fatalf("extra target columns are fine: %v", err)
	}
	_, rows := readTable(t, dst, "users")
	if len(rows) != 1 || rows[0]["email"] != "b" || rows[0]["extra"] != "kept" {
		t.Fatalf("%v", rows)
	}
}

func TestCopyResumesAfterAnInterruption(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		f := fam(src)
		name := map[string]string{"sqlserver": "nvarchar(50)"}[f]
		if name == "" {
			name = "varchar(50)"
		}
		exec(t, src, `CREATE TABLE items (id int NOT NULL PRIMARY KEY, name `+name+`)`,
			`CREATE TABLE tags (id int NOT NULL PRIMARY KEY, label `+name+`)`)
		for i := 1; i <= 25; i++ {
			exec(t, src, fmt.Sprintf(`INSERT INTO items VALUES (%d, 'item %d')`, i, i))
		}
		for i := 1; i <= 3; i++ {
			exec(t, src, fmt.Sprintf(`INSERT INTO tags VALUES (%d, 'tag %d')`, i, i))
		}
		run := func(ctx context.Context, progress func(Progress)) error {
			return Copy(ctx, Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect,
				Batch: 4, Progress: progress})
		}

		ctx, cancel := context.WithCancel(context.Background())
		pages := 0
		err := run(ctx, func(p Progress) {
			if p.Table == "items" {
				pages++
				if pages == 2 {
					cancel()
				}
			}
		})
		cancel()
		if err == nil {
			t.Fatal("the cancelled copy must report it was interrupted")
		}
		if _, rows := tryRead(dst, "items"); len(rows) != 8 {
			t.Fatalf("two committed pages of 4: %d rows on the target", len(rows))
		}

		var events []Progress
		if err := run(context.Background(), func(p Progress) { events = append(events, p) }); err != nil {
			t.Fatal(err)
		}
		if events[0].Table != "items" || events[0].Rows != 12 {
			t.Fatalf("the second run continues after the 8 committed rows: first event %+v", events[0])
		}
		last := events[len(events)-1]
		if last.Table != "tags" || last.Rows != 3 || !last.Done {
			t.Fatalf("last event %+v", last)
		}
		got, want := keyedRows(t, dst, "items", "id"), keyedRows(t, src, "items", "id")
		if len(got) != 25 {
			t.Fatalf("%d rows after resuming, want 25", len(got))
		}
		for k, w := range want {
			if got[k]["name"] != w["name"] {
				t.Errorf("item %s: got %v, want %v", k, got[k], w)
			}
		}

		events = nil
		if err := run(context.Background(), func(p Progress) { events = append(events, p) }); err != nil {
			t.Fatal(err)
		}
		if len(events) != 2 || !events[0].Skipped || events[0].Rows != 25 || !events[1].Skipped {
			t.Fatalf("a finished job copies nothing again: %+v", events)
		}

		if err := Drop(context.Background(), Options{Target: dst.DB, TargetDialect: dst.Dialect}); err != nil {
			t.Fatal(err)
		}
		exec(t, src, `UPDATE items SET name = 'renamed' WHERE id = 1`)
		events = nil
		if err := run(context.Background(), func(p Progress) { events = append(events, p) }); err != nil {
			t.Fatal(err)
		}
		if events[0].Rows != 4 {
			t.Fatalf("after Drop the copy starts over: %+v", events[0])
		}
		if r := keyedRows(t, dst, "items", "id")["1"]; r["name"] != "renamed" {
			t.Fatalf("starting over overwrites copied rows: %v", r)
		}
	})
}

func TestCopyStopsOnKeysLongerThanTheTargetIndexAllows(t *testing.T) {
	for _, d := range engines {
		t.Run("sqlite_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, d)
			exec(t, src, `CREATE TABLE k (code TEXT PRIMARY KEY, part INTEGER)`,
				`INSERT INTO k VALUES ('short', 1), ('`+strings.Repeat("長", 800)+`', 2)`)
			err := copyAll(t, src, dst, 10)
			switch d {
			case "mysql", "mariadb", "sqlserver":
				if err == nil || !strings.Contains(err.Error(), "800 characters, more than") {
					t.Fatalf("an 800-character key does not fit the target's index; want a refusal, got %v", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
