package datasync

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

// makeSchema creates schema, a database on MySQL, on tg, dropped when the
// test ends.
func makeSchema(t *testing.T, tg testdb.Target, schema string) {
	t.Helper()
	switch fam(tg) {
	case "postgres":
		exec(t, tg, `CREATE SCHEMA `+schema)
		t.Cleanup(func() { _, _ = tg.DB.Exec(`DROP SCHEMA IF EXISTS ` + schema + ` CASCADE`) })
	case "mysql":
		exec(t, tg, `CREATE DATABASE `+schema)
		t.Cleanup(func() { _, _ = tg.DB.Exec(`DROP DATABASE IF EXISTS ` + schema) })
	case "sqlserver":
		exec(t, tg, `CREATE SCHEMA `+schema)
	}
}

// otherPostgresDatabase is a new database on the server of tg, a PostgreSQL
// target, so that it can hold schemas of the same names as tg's.
func otherPostgresDatabase(t *testing.T, tg testdb.Target) testdb.Target {
	t.Helper()
	name := randName("t_")
	exec(t, tg, `CREATE DATABASE `+name)
	t.Cleanup(func() { _, _ = tg.DB.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	u, err := url.Parse(tg.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	q := u.Query()
	q.Del("search_path")
	u.RawQuery = q.Encode()
	db, d, err := dburl.Open(u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return testdb.Target{Name: tg.Name, DB: db, Dialect: d, URL: u.String()}
}

// twoSchemaSource creates two schemas on src, each with an orders table of
// the same name and different rows, and the same schemas on dst unless
// dst has none, and returns their names.
func twoSchemaSource(t *testing.T, src, dst testdb.Target) (a, b string) {
	t.Helper()
	a, b = randName("sa_"), randName("sb_")
	for _, s := range []string{a, b} {
		makeSchema(t, src, s)
		if fam(dst) != "sqlite" {
			makeSchema(t, dst, s)
		}
		exec(t, src, `CREATE TABLE `+s+`.orders (id int NOT NULL PRIMARY KEY, note varchar(20))`)
	}
	exec(t, src, `INSERT INTO `+a+`.orders (id, note) VALUES (1, 'a1')`, `INSERT INTO `+a+`.orders (id, note) VALUES (2, 'a2')`,
		`INSERT INTO `+b+`.orders (id, note) VALUES (1, 'b1')`, `INSERT INTO `+b+`.orders (id, note) VALUES (3, 'b3')`)
	return a, b
}

// schemaTable names on tg the table orders of schema s is copied to.
func schemaTable(tg testdb.Target, s string) string {
	if fam(tg) == "sqlite" {
		return `"` + s + `_orders"`
	}
	return s + ".orders"
}

// holds lists the rows of table on tg as id:memo, by id.
func holds(t *testing.T, tg testdb.Target, table string) []string {
	t.Helper()
	rows, err := tg.DB.Query(`SELECT id, memo FROM ` + table + ` ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int
		var memo string
		if err := rows.Scan(&id, &memo); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%d:%s", id, memo))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestCopySeveralSchemas copies two schemas that each have an orders table,
// with different rows, in one job: each table's rows must land in its own
// schema (or schema_ table on SQLite), with its own checkpoint, and rules
// keyed by schema.table must reach only that schema's table while a key
// with the table alone reaches both.
func TestCopySeveralSchemas(t *testing.T) {
	pairs := [][2]string{{"postgres", "postgres"}, {"mysql", "mariadb"}, {"sqlserver", "sqlserver"}, {"postgres", "sqlite"}, {"sqlserver", "postgres"}}
	for _, p := range pairs {
		t.Run(p[0]+"_to_"+p[1], func(t *testing.T) {
			src, dst := testdb.Open(t, p[0]), testdb.Open(t, p[1])
			if p[0] == p[1] && p[0] == "postgres" {
				dst = otherPostgresDatabase(t, dst)
			}
			a, b := twoSchemaSource(t, src, dst)
			ctx := context.Background()
			done := map[string]bool{}
			opts := Options{
				Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect,
				Schemas: []string{a, b},
				Where:   map[string]string{a + ".orders": "id > 1"},
				Rename:  map[string]string{"orders.note": "memo"},
				Progress: func(p Progress) {
					if p.Done {
						done[p.Table] = true
					}
				},
			}
			if err := Check(ctx, opts); err != nil {
				t.Fatal(err)
			}
			if err := Copy(ctx, opts); err != nil {
				t.Fatal(err)
			}
			if got := holds(t, dst, schemaTable(dst, a)); !slices.Equal(got, []string{"2:a2"}) {
				t.Fatalf("%s.orders holds %v, want only 2:a2 (its --where)", a, got)
			}
			if got := holds(t, dst, schemaTable(dst, b)); !slices.Equal(got, []string{"1:b1", "3:b3"}) {
				t.Fatalf("%s.orders holds %v, want 1:b1 3:b3", b, got)
			}
			ids := []string{a + ".orders", b + ".orders"}
			if !done[ids[0]] || !done[ids[1]] {
				t.Fatalf("progress reported %v, want %v", done, ids)
			}

			checks, err := Verify(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			if len(checks) != 2 || checks[0].Table != ids[0] || checks[1].Table != ids[1] || !checks[0].OK() || !checks[1].OK() {
				t.Fatalf("verify: %+v", checks)
			}
			st := status(t, dst)
			var names []string
			for _, tb := range st.Tables {
				names = append(names, tb.Table)
			}
			if !slices.Equal(names, ids) {
				t.Fatalf("status lists %v, want %v", names, ids)
			}
			clear(done)
			skipped := 0
			opts.Progress = func(p Progress) {
				if p.Skipped {
					skipped++
				}
			}
			if err := Copy(ctx, opts); err != nil || skipped != 2 {
				t.Fatalf("a second copy skipped %d tables: %v", skipped, err)
			}
			if err := Drop(ctx, Options{Target: dst.DB, TargetDialect: dst.Dialect}); err != nil {
				t.Fatal(err)
			}
			if st := status(t, dst); len(st.Tables) != 0 {
				t.Fatalf("status after drop: %+v", st)
			}
		})
	}
}

// TestCopySeveralSchemasRefusesSQLite: a SQLite source has no schemas to
// pick.
func TestCopySeveralSchemasRefusesSQLite(t *testing.T) {
	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "sqlite")
	exec(t, src, `CREATE TABLE orders (id int NOT NULL PRIMARY KEY)`)
	err := Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect, Schemas: []string{"main"}})
	if err == nil || !strings.Contains(err.Error(), "SQLite has none") {
		t.Fatalf("got %v", err)
	}
}

// TestRuleKeysWithSchemas: "schema.table" is read as a schema's table only
// when that schema has that table, so a table named like a schema keeps its
// "table.column" keys, and a key with the table alone reaches the table of
// that name in every schema.
func TestRuleKeysWithSchemas(t *testing.T) {
	salesOrders := &table{schema: "sales", name: "orders", cols: []*column{{name: "id"}}}
	hrOrders := &table{schema: "hr", name: "orders", cols: []*column{{name: "id"}}}
	hrSales := &table{schema: "hr", name: "sales", cols: []*column{{name: "orders"}}}
	tables := []*table{salesOrders, hrOrders, hrSales}
	for _, c := range []struct {
		key  string
		want []*table
		col  string
	}{
		{"sales.orders", []*table{salesOrders}, ""},
		{"sales.orders.id", []*table{salesOrders}, "id"},
		{"orders", []*table{salesOrders, hrOrders}, ""},
		{"orders.id", []*table{salesOrders, hrOrders}, "id"},
		{"hr.sales.orders", []*table{hrSales}, "orders"},
		{"sales", []*table{hrSales}, ""},
		{"hr.missing", nil, "missing"},
	} {
		got, col, _ := ruleTables(tables, c.key)
		if !slices.Equal(got, c.want) || col != c.col {
			var ids []string
			for _, t := range got {
				ids = append(ids, t.id())
			}
			t.Errorf("%s: got %v and column %q", c.key, ids, col)
		}
	}
}
