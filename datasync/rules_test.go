package datasync

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/internal/testdb"
)

func createOrders(t *testing.T, tg testdb.Target) {
	t.Helper()
	exec(t, tg, `CREATE TABLE orders (id int NOT NULL PRIMARY KEY, status varchar(20), qty int, price int, note varchar(50))`,
		`INSERT INTO orders VALUES (1, 'open', 2, 5, 'a'), (2, 'draft', 1, 1, 'b'), (3, 'open', 3, 4, 'c')`)
}

func ruleOpts(src, dst testdb.Target) Options {
	return Options{
		Source: src.DB, SourceDialect: src.Dialect, SourceURL: src.URL, Target: dst.DB, TargetDialect: dst.Dialect, Once: true,
		Rename:  map[string]string{"orders": "sales", "orders.qty": "quantity"},
		Columns: map[string][]string{"orders": {"id", "status", "qty"}},
		Where:   map[string]string{"orders": "status <> 'draft'"},
		Add:     map[string]Computed{"orders.total": {Type: "int", Expr: "qty * price"}},
	}
}

// salesRows reads the target's sales table as "id:status:quantity:total".
func salesRows(t *testing.T, dst testdb.Target) []string {
	t.Helper()
	tbl, rows := readTable(t, dst, "sales")
	var names []string
	for _, c := range tbl.cols {
		names = append(names, c.name)
	}
	if strings.Join(names, ",") != "id,status,quantity,total" {
		t.Fatalf("sales has columns %v", names)
	}
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprintf("%v:%v:%v:%v", r["id"], r["status"], r["quantity"], r["total"]))
	}
	slices.Sort(out)
	return out
}

// The rules shape what reaches the target both in the copy and while
// following changes: a row that starts or stops matching the condition
// appears or disappears, and a computed column follows its inputs, even an
// input that is not copied itself.
func TestSyncAppliesRenameColumnsWhereAndAdd(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createOrders(t, src)
		opts := ruleOpts(src, dst)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if got, want := salesRows(t, dst), []string{"1:open:2:10", "3:open:3:12"}; !slices.Equal(got, want) {
			t.Fatalf("after the copy: %v, want %v", got, want)
		}
		exec(t, src, `UPDATE orders SET status = 'draft' WHERE id = 1`, `UPDATE orders SET status = 'open' WHERE id = 2`,
			`UPDATE orders SET price = 10 WHERE id = 3`, `INSERT INTO orders VALUES (4, 'open', 1, 7, 'd')`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if got, want := salesRows(t, dst), []string{"2:open:1:1", "3:open:3:30", "4:open:1:7"}; !slices.Equal(got, want) {
			t.Fatalf("after following changes: %v, want %v", got, want)
		}
	})
}

func TestRulesThatCannotWorkStopTheCopy(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Options)
		want string
	}{
		{"unknown table", func(o *Options) { o.Where = map[string]string{"nope": "1 = 1"} }, "--where nope: no such table"},
		{"unknown column", func(o *Options) { o.Columns["orders"] = []string{"id", "nope"} }, "orders has no column nope"},
		{"key left out", func(o *Options) { o.Columns["orders"] = []string{"status"} }, "primary key column id must be copied"},
		{"bad condition", func(o *Options) { o.Where["orders"] = "no_such_column = 1" }, "orders: the source cannot run its --where or --add"},
		{"bad expression", func(o *Options) { o.Add["orders.total"] = Computed{Type: "int", Expr: "nope + 1"} }, "the source cannot run"},
		{"existing column", func(o *Options) { o.Add["orders.status"] = Computed{Type: "int", Expr: "1"} }, "orders already has a column status"},
		{"rename of a column left out", func(o *Options) { o.Rename["orders.note"] = "memo" }, "orders has no column note among the ones copied"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "sqlite")
			createOrders(t, src)
			opts := ruleOpts(src, dst)
			c.edit(&opts)
			err := Copy(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want an error with %q, got %v", c.want, err)
			}
			if tables := targetTables(t, dst); len(tables) != 0 {
				t.Fatalf("nothing may be written before the rules are checked: %v", tables)
			}
		})
	}
}

// Document stores take the same rules, and a SQL NULL leaves its field
// out of the document.
func TestRulesIntoDocumentStores(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "sqlite")
		createOrders(t, src)
		exec(t, src, `INSERT INTO orders VALUES (5, 'open', NULL, 2, 'e')`)
		opts := ruleOpts(src, src)
		opts.Target, opts.TargetDialect, opts.TargetURL = nil, nil, dst.url
		if err := Copy(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		docs := dst.read(t, &table{name: "sales", cols: []*column{{name: "id", kind: kindInt32}, {name: "status", kind: kindString},
			{name: "quantity", kind: kindInt32}, {name: "total", kind: kindInt32}, {name: "note", kind: kindString}}})
		var got []string
		for _, d := range docs {
			var fields []string
			for _, f := range []string{"id", "status", "quantity", "total", "note"} {
				if v, ok := d[f]; ok {
					fields = append(fields, fmt.Sprintf("%s=%v", f, v))
				}
			}
			got = append(got, strings.Join(fields, " "))
		}
		slices.Sort(got)
		want := []string{"id=1 status=open quantity=2 total=10", "id=3 status=open quantity=3 total=12", "id=5 status=open"}
		if !slices.Equal(got, want) {
			t.Fatalf("documents %q, want %q", got, want)
		}
	})
}

// The target's own rules: a row the target has locked is not overwritten,
// a column the target computes from the written row follows it, and a row
// deleted on the source is marked instead of deleted.
func TestSyncAppliesTargetRules(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createOrders(t, src)
		exec(t, dst, `CREATE TABLE orders (id int NOT NULL PRIMARY KEY, status varchar(20), qty int, price int, note varchar(50),
			locked int DEFAULT 0, flag int, deleted int)`)
		opts := Options{
			Source: src.DB, SourceDialect: src.Dialect, SourceURL: src.URL, Target: dst.DB, TargetDialect: dst.Dialect, Once: true,
			TargetWhere: map[string]string{"orders": "status <> 'locked'"},
			TargetAdd:   map[string]Computed{"orders.flag": {Expr: "CASE WHEN status = 'locked' THEN 1 ELSE 0 END"}},
			OnDelete:    map[string]string{"orders": "deleted = 1"},
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		exec(t, dst, `UPDATE orders SET status = 'locked' WHERE id = 3`)
		exec(t, src, `UPDATE orders SET status = 'locked' WHERE id = 1`, `DELETE FROM orders WHERE id = 2`,
			`UPDATE orders SET qty = 99 WHERE id = 3`, `INSERT INTO orders VALUES (4, 'locked', 1, 7, 'd')`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		_, rows := readTable(t, dst, "orders")
		var got []string
		for _, r := range rows {
			got = append(got, fmt.Sprintf("%v:%v:%v:%v:%v", r["id"], r["status"], r["qty"], r["flag"], r["deleted"]))
		}
		slices.Sort(got)
		want := []string{"1:locked:2:1:<nil>", "2:draft:1:0:1", "3:locked:3:0:<nil>", "4:locked:1:1:<nil>"}
		if !slices.Equal(got, want) {
			t.Fatalf("target rows %v, want %v", got, want)
		}
	})
}

// A document store keeps rows deleted on the source with --on-delete keep,
// and refuses the rules only SQL can run.
func TestDocumentStoresKeepDeletedRows(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "sqlite")
		createOrders(t, src)
		opts := Options{Source: src.DB, SourceDialect: src.Dialect, SourceURL: src.URL, TargetURL: dst.url, Once: true,
			TargetWhere: map[string]string{"orders": "locked = 0"}}
		if err := Sync(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "need a SQL target") {
			t.Fatalf("--target-where on a document store: %v", err)
		}
		opts.TargetWhere, opts.OnDelete = nil, map[string]string{"orders": "keep"}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		exec(t, src, `DELETE FROM orders WHERE id = 2`, `UPDATE orders SET qty = 5 WHERE id = 1`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		docs := dst.read(t, &table{name: "orders", cols: []*column{{name: "id", kind: kindInt32}, {name: "qty", kind: kindInt32}}})
		var got []string
		for _, d := range docs {
			got = append(got, fmt.Sprintf("%v:%v", d["id"], d["qty"]))
		}
		slices.Sort(got)
		if want := []string{"1:5", "2:1", "3:3"}; !slices.Equal(got, want) {
			t.Fatalf("documents %v, want %v", got, want)
		}
	})
}

func TestTablePatternsAndExclusions(t *testing.T) {
	src := testdb.Open(t, "sqlite")
	exec(t, src, `CREATE TABLE orders (id int PRIMARY KEY)`, `CREATE TABLE order_items (id int PRIMARY KEY)`,
		`CREATE TABLE users (id int PRIMARY KEY)`, `CREATE TABLE audit_log (id int PRIMARY KEY)`)
	cases := []struct {
		tables, exclude []string
		want            string
	}{
		{[]string{"order*", "users"}, []string{"order_items"}, "orders,users"},
		{nil, []string{"audit_*"}, "order_items,orders,users"},
		{[]string{"nope*"}, nil, `source has no table "nope*"`},
		{nil, []string{"audit"}, `--exclude "audit" matches none`},
		{[]string{"[x"}, nil, "syntax error in pattern"},
	}
	for _, c := range cases {
		dst := testdb.Open(t, "sqlite")
		var copied []string
		opts := Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect,
			Tables: c.tables, Exclude: c.exclude, Progress: func(p Progress) { copied = append(copied, p.Table) }}
		err := Copy(context.Background(), opts)
		got := ""
		if err != nil {
			got = err.Error()
		} else {
			slices.Sort(copied)
			got = strings.Join(slices.Compact(copied), ",")
		}
		if !strings.Contains(got, c.want) {
			t.Errorf("tables %v, exclude %v: got %q, want %q", c.tables, c.exclude, got, c.want)
		}
	}
}

// Verify finds rows the target lost, changed or gained, with the job's
// rules applied to what it compares.
func TestVerifyFindsWhatDiffers(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createOrders(t, src)
		opts := ruleOpts(src, dst)
		opts.Batch = 1
		if err := Copy(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		checks, err := Verify(context.Background(), opts)
		if err != nil || len(checks) != 1 || !checks[0].OK() || checks[0].Rows != 2 {
			t.Fatalf("right after the copy: %+v %v", checks, err)
		}
		exec(t, dst, `DELETE FROM sales WHERE id = 1`, `UPDATE sales SET total = 99 WHERE id = 3`,
			`INSERT INTO sales (id, status, quantity, total) VALUES (7, 'x', 1, 1), (8, 'y', 1, 1)`)
		checks, err = Verify(context.Background(), opts)
		if err != nil || len(checks) != 1 {
			t.Fatal(checks, err)
		}
		c := checks[0]
		if c.Missing != 1 || c.Different != 1 || c.Extra != 2 || !strings.Contains(strings.Join(c.Examples, "\n"), "differs in total") {
			t.Fatalf("got %+v", c)
		}
	})
}

func TestVerifyComparesDocuments(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "sqlite")
		createOrders(t, src)
		opts := Options{Source: src.DB, SourceDialect: src.Dialect, TargetURL: dst.url, Batch: 2,
			Rename: map[string]string{"orders.qty": "quantity"}, Where: map[string]string{"orders": "status <> 'draft'"}}
		if err := Copy(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		checks, err := Verify(context.Background(), opts)
		if err != nil || len(checks) != 1 || !checks[0].OK() || checks[0].Rows != 2 {
			t.Fatalf("right after the copy: %+v %v", checks, err)
		}
		exec(t, src, `UPDATE orders SET qty = 7, note = NULL WHERE id = 3`, `DELETE FROM orders WHERE id = 1`,
			`INSERT INTO orders VALUES (4, 'open', 1, 1, 'd')`)
		checks, err = Verify(context.Background(), opts)
		if err != nil || len(checks) != 1 {
			t.Fatal(checks, err)
		}
		c := checks[0]
		if c.Missing != 1 || c.Different != 1 || c.Extra != 1 || !strings.Contains(strings.Join(c.Examples, "\n"), "row id=3 differs in quantity: source 7, target 3") {
			t.Fatalf("got %+v", c)
		}
		opts.Tables, opts.Rename = []string{"orders"}, map[string]string{"orders": "elsewhere"}
		if checks, err = Verify(context.Background(), opts); err != nil || checks[0].Problem != "the target has no elsewhere" {
			t.Fatalf("a missing index or collection: %+v %v", checks, err)
		}
	})
}
