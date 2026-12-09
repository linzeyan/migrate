package datasync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate/internal/testdb"
)

var engines = []string{"sqlite", "postgres", "mysql", "mariadb", "sqlserver"}

func fam(tg testdb.Target) string { return tg.Dialect.Family() }

func exec(t *testing.T, tg testdb.Target, stmts ...string) {
	t.Helper()
	for _, s := range stmts {
		testdb.MustExec(t, tg.DB, s)
	}
}

// readTable returns every row of name on tg in primary-key order, each
// value read the way sync reads a source.
func readTable(t *testing.T, tg testdb.Target, name string) (*table, []map[string]any) {
	t.Helper()
	ctx := context.Background()
	e, err := open(ctx, tg.DB, tg.Dialect)
	if err != nil {
		t.Fatal(err)
	}
	defer e.conn.Close()
	tables, err := inspect(ctx, e.conn, e.family, true)
	if err != nil {
		t.Fatal(err)
	}
	var tbl *table
	for _, x := range tables {
		if x.name == name {
			tbl = x
		}
	}
	if tbl == nil {
		t.Fatalf("%s has no table %s", tg.Name, name)
	}
	for _, c := range tbl.cols {
		if c.err != nil {
			t.Fatalf("%s.%s on %s: %v", name, c.name, tg.Name, c.err)
		}
	}
	stmt, err := e.conn.PrepareContext(ctx, pageQuery(e.family, tbl, true, 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stmt.Close() }()
	rows, err := stmt.QueryContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	vals, _, err := readPage(rows, tbl, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for i := 0; i < len(vals); i += len(tbl.cols) {
		m := map[string]any{}
		for j, c := range tbl.cols {
			m[c.name] = vals[i+j]
		}
		out = append(out, m)
	}
	return tbl, out
}

// sameValue compares a value read back from the target with the canonical
// value written to the source, by the source column's kind. Times may differ
// by less than tol, the target's precision.
func sameValue(k kind, want, got any, tol time.Duration) bool {
	if want == nil || got == nil {
		return want == nil && got == nil
	}
	switch k {
	case kindDecimal:
		a, ok1 := new(big.Rat).SetString(fmt.Sprint(want))
		b, ok2 := new(big.Rat).SetString(fmt.Sprint(got))
		return ok1 && ok2 && a.Cmp(b) == 0
	case kindBytes:
		g, ok := got.([]byte)
		return ok && bytes.Equal(want.([]byte), g)
	case kindDate, kindTimestamp, kindTimestampTZ:
		g, ok := got.(time.Time)
		if !ok {
			return false
		}
		d := want.(time.Time).Sub(g)
		return d == 0 || d.Abs() < tol
	case kindTime:
		w, _ := toTimeOfDay(want)
		g, err := toTimeOfDay(got)
		return err == nil && w == g
	case kindJSON:
		s, ok := got.(string)
		return ok && sameJSON(want.(string), s)
	case kindUUID:
		s, ok := got.(string)
		return ok && strings.EqualFold(want.(string), strings.TrimSpace(s))
	}
	return want == got
}

func sameJSON(a, b string) bool {
	var x, y any
	da, db := json.NewDecoder(strings.NewReader(a)), json.NewDecoder(strings.NewReader(b))
	da.UseNumber()
	db.UseNumber()
	if da.Decode(&x) != nil || db.Decode(&y) != nil {
		return false
	}
	return jsonEqual(x, y)
}

func jsonEqual(x, y any) bool {
	switch a := x.(type) {
	case json.Number:
		b, ok := y.(json.Number)
		if !ok {
			return false
		}
		ra, ok1 := new(big.Rat).SetString(string(a))
		rb, ok2 := new(big.Rat).SetString(string(b))
		return ok1 && ok2 && ra.Cmp(rb) == 0
	case map[string]any:
		b, ok := y.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for k, v := range a {
			w, ok := b[k]
			if !ok || !jsonEqual(v, w) {
				return false
			}
		}
		return true
	case []any:
		b, ok := y.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i := range a {
			if !jsonEqual(a[i], b[i]) {
				return false
			}
		}
		return true
	}
	return x == y
}

func precision(family string) time.Duration {
	switch family {
	case "postgres", "mysql":
		return time.Microsecond
	}
	return 0
}

func show(v any) string {
	s := fmt.Sprintf("%#v", v)
	if t, ok := v.(time.Time); ok {
		s = t.Format(time.RFC3339Nano)
	}
	if len(s) > 120 {
		s = s[:120] + fmt.Sprintf("… (%d bytes)", len(s))
	}
	return s
}

// checkRows compares the target's rows with want, row by row in key order,
// each column by kinds[column].
func checkRows(t *testing.T, dst testdb.Target, name string, kinds map[string]kind, want []map[string]any) *table {
	t.Helper()
	tbl, got := readTable(t, dst, name)
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows on the target, want %d", name, len(got), len(want))
	}
	for i := range want {
		for col, k := range kinds {
			w, g := want[i][col], got[i][col]
			if !sameValue(k, w, g, precision(fam(dst))) {
				t.Errorf("%s row %d, %s (%s): got %s, want %s", name, i+1, col, k, show(g), show(w))
			}
		}
	}
	return tbl
}

func copyAll(t *testing.T, src, dst testdb.Target, batch int, tables ...string) error {
	t.Helper()
	return Copy(context.Background(), Options{
		Source: src.DB, SourceDialect: src.Dialect,
		Target: dst.DB, TargetDialect: dst.Dialect,
		Tables: tables, Batch: batch,
	})
}
