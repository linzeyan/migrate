package datasync

import (
	"strings"
	"testing"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/linzeyan/migrate/internal/testdb"
)

// variant is one text, binary or JSON column type of an engine, with what
// it can hold: limit in characters (bytes when inBytes), 0 for unbounded;
// latin when the column stores a single-byte code page.
type variant struct {
	name, native string
	kind         kind
	limit        int
	inBytes      bool
	utf16        bool
	latin        bool
	fixed        bool
}

var variants = map[string][]variant{
	"postgres": {
		{name: "c_char", native: "char(5)", kind: kindString, limit: 5, fixed: true},
		{name: "c_vc", native: "varchar(20)", kind: kindString, limit: 20},
		{name: "c_vcn", native: "varchar", kind: kindString},
		{name: "c_text", native: "text", kind: kindString},
		{name: "c_bytea", native: "bytea", kind: kindBytes},
		{name: "c_json", native: "json", kind: kindJSON},
		{name: "c_jsonb", native: "jsonb", kind: kindJSON},
	},
	"mysql": {
		{name: "c_char", native: "char(5)", kind: kindString, limit: 5, fixed: true},
		{name: "c_vc", native: "varchar(20)", kind: kindString, limit: 20},
		{name: "c_tt", native: "tinytext", kind: kindString, limit: 255, inBytes: true},
		{name: "c_text", native: "text", kind: kindString, limit: 65535, inBytes: true},
		{name: "c_mt", native: "mediumtext", kind: kindString},
		{name: "c_lt", native: "longtext", kind: kindString},
		{name: "c_latin", native: "varchar(20) CHARACTER SET latin1", kind: kindString, limit: 20, latin: true},
		{name: "c_bin", native: "binary(5)", kind: kindBytes, limit: 5, fixed: true},
		{name: "c_vb", native: "varbinary(20)", kind: kindBytes, limit: 20},
		{name: "c_tb", native: "tinyblob", kind: kindBytes, limit: 255},
		{name: "c_blob", native: "blob", kind: kindBytes, limit: 65535},
		{name: "c_mb", native: "mediumblob", kind: kindBytes},
		{name: "c_lb", native: "longblob", kind: kindBytes},
		{name: "c_json", native: "json", kind: kindJSON},
	},
	"sqlserver": {
		{name: "c_char", native: "char(5)", kind: kindString, limit: 5, fixed: true, latin: true},
		{name: "c_vc", native: "varchar(20)", kind: kindString, limit: 20, latin: true},
		{name: "c_vmax", native: "varchar(max)", kind: kindString, latin: true},
		{name: "c_text", native: "text", kind: kindString, latin: true},
		{name: "c_nchar", native: "nchar(5)", kind: kindString, limit: 5, utf16: true, fixed: true},
		{name: "c_nvc", native: "nvarchar(20)", kind: kindString, limit: 20, utf16: true},
		{name: "c_nvmax", native: "nvarchar(max)", kind: kindString},
		{name: "c_ntext", native: "ntext", kind: kindString},
		{name: "c_utf8", native: "varchar(40) COLLATE Latin1_General_100_CI_AS_SC_UTF8", kind: kindString, limit: 40, inBytes: true},
		{name: "c_bin", native: "binary(5)", kind: kindBytes, limit: 5, fixed: true},
		{name: "c_vb", native: "varbinary(20)", kind: kindBytes, limit: 20},
		{name: "c_vbmax", native: "varbinary(max)", kind: kindBytes},
		{name: "c_image", native: "image", kind: kindBytes},
	},
	"sqlite": {
		{name: "c_char", native: "CHAR(5)", kind: kindString},
		{name: "c_vc", native: "VARCHAR(20)", kind: kindString},
		{name: "c_nvc", native: "NVARCHAR(20)", kind: kindString},
		{name: "c_text", native: "TEXT", kind: kindString},
		{name: "c_clob", native: "CLOB", kind: kindString},
		{name: "c_blob", native: "BLOB", kind: kindBytes},
		{name: "c_json", native: "JSON", kind: kindJSON},
	},
}

var (
	texts = []any{"hello", "café ñ", "中文😀", "", nil, "two  trailing  ", strings.Repeat("long text 長い ", 6000),
		"line1\nline2\ttab\r\n", `quote ' double " back \ percent % under _`}
	blobs = []any{[]byte{0, 1, 0xff}, []byte("five!"), []byte{}, nil, []byte(strings.Repeat("\x00\x7f\x80\xff", 25000)),
		[]byte("ascii"), []byte{0xde, 0xad, 0xbe, 0xef}, []byte{0}, []byte("中")}
	jsons = []any{`{"a":1,"b":[true,null]}`, `[]`, `"s"`, `null`, nil, `{"中文":"😀"}`, wideJSON(2000), `-1.5e-7`, `{}`}
)

func latin1(s string) bool {
	for _, r := range s {
		if r > 0xff {
			return false
		}
	}
	return true
}

// holds says whether v survives a column of this variant on its own engine.
func (v variant) holds(x any) bool {
	switch s := x.(type) {
	case nil:
		return true
	case string:
		if v.kind == kindJSON {
			return true
		}
		if v.latin && !latin1(s) {
			return false
		}
		if v.fixed && strings.TrimRight(s, " ") != s {
			return false
		}
		n := utf8.RuneCountInString(s)
		switch {
		case v.inBytes:
			n = len(s)
		case v.utf16:
			n = len(utf16.Encode([]rune(s)))
		}
		return v.limit == 0 || n <= v.limit
	case []byte:
		if v.fixed {
			return len(s) == v.limit
		}
		return v.limit == 0 || len(s) <= v.limit
	}
	return false
}

func variantRows(vs []variant) []map[string]any {
	rows := make([]map[string]any, len(texts))
	for i := range rows {
		rows[i] = map[string]any{"id": int64(i + 1)}
		for _, v := range vs {
			pool := texts
			switch v.kind {
			case kindBytes:
				pool = blobs
			case kindJSON:
				pool = jsons
			}
			if x := pool[i]; v.holds(x) {
				rows[i][v.name] = x
			} else {
				rows[i][v.name] = nil
			}
		}
	}
	return rows
}

func createVariants(t *testing.T, tg testdb.Target) ([]variant, []map[string]any) {
	t.Helper()
	f := fam(tg)
	vs := variants[f]
	cols := []string{"id int NOT NULL PRIMARY KEY"}
	names := []string{"id"}
	ph := []string{placeholder(f, 1)}
	for i, v := range vs {
		cols = append(cols, v.name+" "+v.native)
		names = append(names, v.name)
		ph = append(ph, placeholder(f, i+2))
	}
	exec(t, tg, "CREATE TABLE variants ("+strings.Join(cols, ", ")+")")
	rows := variantRows(vs)
	for _, r := range rows {
		args := []any{r["id"]}
		for _, v := range vs {
			b, err := bind(f, v.kind, r[v.name])
			if err != nil {
				t.Fatal(err)
			}
			if b == nil && v.kind == kindBytes {
				b = []byte(nil)
			}
			args = append(args, b)
		}
		q := "INSERT INTO variants (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(ph, ", ") + ")"
		if _, err := tg.DB.Exec(q, args...); err != nil {
			t.Fatalf("seed row %v on %s: %v", r["id"], tg.Name, err)
		}
	}
	return vs, rows
}

// TestCopyTextBinaryAndJSONTypesRoundTrip copies every text, binary and
// JSON column type of each engine to every engine and back to a fresh
// database of the first, and requires the same values at both stops.
func TestCopyTextBinaryAndJSONTypesRoundTrip(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		vs, rows := createVariants(t, src)
		kinds := map[string]kind{}
		for _, v := range vs {
			kinds[v.name] = v.kind
		}
		checkRows(t, src, "variants", kinds, rows)
		if err := copyAll(t, src, dst, 3); err != nil {
			t.Fatal(err)
		}
		checkRows(t, dst, "variants", kinds, rows)
		back := testdb.Open(t, src.Name)
		if err := copyAll(t, dst, back, 3); err != nil {
			t.Fatalf("copying back to %s: %v", src.Name, err)
		}
		checkRows(t, back, "variants", kinds, rows)
	})
}

func TestVariantValuesFitTheirColumns(t *testing.T) {
	for f, vs := range variants {
		for _, r := range variantRows(vs) {
			for _, v := range vs {
				if x := r[v.name]; x != nil && !v.holds(x) {
					t.Errorf("%s %s row %v: %v does not fit", f, v.name, r["id"], x)
				}
			}
		}
		filled := 0
		for _, r := range variantRows(vs) {
			for _, v := range vs {
				if r[v.name] != nil {
					filled++
				}
			}
		}
		if filled < len(vs)*3 {
			t.Errorf("%s: only %d values are not NULL", f, filled)
		}
	}
}
