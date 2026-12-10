package datasync

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linzeyan/migrate/internal/testdb"
)

// followers are the engines Sync can follow the changes of.
var followers = []string{"sqlite", "postgres", "mysql", "mariadb", "sqlserver"}

// eachFollowPair runs fn for every follower source and every target.
func eachFollowPair(t *testing.T, fn func(t *testing.T, src, dst testdb.Target)) {
	t.Helper()
	for _, s := range followers {
		for _, d := range engines {
			t.Run(s+"_to_"+d, func(t *testing.T) { fn(t, openSource(t, s), testdb.Open(t, d)) })
		}
	}
}

// openSource opens a database to follow; on PostgreSQL the replication
// slots and publications the test leaves are dropped when it ends, since
// a server has only a few slots.
func openSource(t *testing.T, name string) testdb.Target {
	t.Helper()
	tg := testdb.Open(t, name)
	switch name {
	case "postgres":
		t.Cleanup(func() { dropSlots(t, tg) })
	case "sqlserver":
		// The capture job polls every 5 seconds by default; 1 keeps the
		// tests quick.
		exec(t, tg, `EXEC sp_configure 'max text repl size', -1`, `RECONFIGURE`, `EXEC sys.sp_cdc_enable_db`,
			`EXEC sys.sp_cdc_add_job @job_type = N'capture', @pollinginterval = 1`)
		t.Cleanup(func() { _, _ = tg.DB.Exec(`EXEC sys.sp_cdc_disable_db`) })
	}
	return tg
}

func dropSlots(t *testing.T, tg testdb.Target) {
	t.Helper()
	ctx := context.Background()
	slots, err := tg.DB.QueryContext(ctx, `SELECT pubname FROM pg_publication WHERE pubname LIKE 'migrate_sync_%'
		AND EXISTS (SELECT 1 FROM pg_publication_tables p WHERE p.pubname = pg_publication.pubname AND p.schemaname = current_schema())`)
	if err != nil {
		t.Error(err)
		return
	}
	var names []string
	for slots.Next() {
		var n string
		if err := slots.Scan(&n); err != nil {
			t.Error(err)
		}
		names = append(names, n)
	}
	slots.Close()
	for _, n := range names {
		deadline := time.Now().Add(10 * time.Second)
		for {
			_, _ = tg.DB.ExecContext(ctx, `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active`, n)
			_, err := tg.DB.ExecContext(ctx, `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1`, n)
			if err == nil || time.Now().After(deadline) {
				if err != nil {
					t.Errorf("drop slot %s: %v", n, err)
				}
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if _, err := tg.DB.ExecContext(ctx, `DROP PUBLICATION IF EXISTS `+quoteIdent("postgres", n)); err != nil {
			t.Errorf("drop publication %s: %v", n, err)
		}
	}
}

func syncOpts(src, dst testdb.Target, batch int) Options {
	return Options{
		Source: src.DB, SourceDialect: src.Dialect, SourceURL: src.URL,
		Target: dst.DB, TargetDialect: dst.Dialect,
		Batch: batch, Once: true,
	}
}

func createFollowTables(t *testing.T, src testdb.Target, rows int) {
	t.Helper()
	exec(t, src,
		`CREATE TABLE items (id int NOT NULL PRIMARY KEY, name varchar(50), qty int, price decimal(10,2), note varchar(200))`,
		`CREATE TABLE pairs (a varchar(20) NOT NULL, b int NOT NULL, v varchar(20), PRIMARY KEY (a, b))`)
	for i := 1; i <= rows; i++ {
		exec(t, src, fmt.Sprintf(`INSERT INTO items (id, name, qty, price, note) VALUES (%d, 'item %d', %d, %d.25, NULL)`, i, i, i*10, i))
	}
	exec(t, src, `INSERT INTO pairs (a, b, v) VALUES ('x', 1, 'one'), ('x', 2, 'two'), ('Y', 1, 'big y')`)
}

// mismatch compares a table on the source and the target, row by row by
// primary key, and describes the first difference, or returns "". Rows are
// matched by key because the two engines may order text keys differently.
func mismatch(t *testing.T, src, dst testdb.Target, name string) string {
	t.Helper()
	tbl, want := readTable(t, src, name)
	_, got := readTable(t, dst, name)
	if len(got) != len(want) {
		return fmt.Sprintf("%s: %d rows on the target, %d on the source", name, len(got), len(want))
	}
	id := func(r map[string]any) string {
		key := make([]any, len(tbl.key))
		for i, k := range tbl.key {
			key[i] = r[k.name]
			if r, err := ratOf(fmt.Sprint(key[i])); err == nil && k.kind == kindDecimal {
				key[i] = ratText(r)
			}
		}
		return keyID(key)
	}
	byKey := map[string]map[string]any{}
	for _, r := range got {
		byKey[id(r)] = r
	}
	for _, w := range want {
		g, ok := byKey[id(w)]
		if !ok {
			return fmt.Sprintf("%s: the target has no row %s", name, id(w))
		}
		for _, c := range tbl.cols {
			if !sameValue(c.kind, w[c.name], g[c.name], precision(fam(dst))) {
				return fmt.Sprintf("%s row %s, %s: target has %s, source %s", name, id(w), c.name, show(g[c.name]), show(w[c.name]))
			}
		}
	}
	return ""
}

func requireSame(t *testing.T, src, dst testdb.Target, names ...string) {
	t.Helper()
	for _, n := range names {
		if m := mismatch(t, src, dst, n); m != "" {
			t.Fatal(m)
		}
	}
}

// changeRows makes inserts, updates, deletes and a primary key change on
// the source, round n of them.
func changeRows(t *testing.T, src testdb.Target, n int) {
	t.Helper()
	base := 1000 * n
	exec(t, src,
		fmt.Sprintf(`INSERT INTO items (id, name, qty, price, note) VALUES (%d, 'new %d', 1, 9.99, 'added')`, base+1, n),
		fmt.Sprintf(`INSERT INTO items (id, name, qty, price, note) VALUES (%d, 'new %d b', 2, 0.01, NULL)`, base+2, n),
		fmt.Sprintf(`UPDATE items SET qty = qty + 1, note = 'updated %d' WHERE id IN (2, 3)`, n),
		fmt.Sprintf(`DELETE FROM items WHERE id = %d`, 4+n),
		fmt.Sprintf(`UPDATE items SET id = %d WHERE id = %d`, base+3, 10+n),
		fmt.Sprintf(`INSERT INTO pairs (a, b, v) VALUES ('z%d', %d, 'new')`, n, n),
		fmt.Sprintf(`UPDATE pairs SET v = 'changed %d' WHERE a = 'x' AND b = 1`, n),
		fmt.Sprintf(`UPDATE pairs SET b = %d WHERE a = 'Y' AND b = %d`, n+100, map[bool]int{true: 1, false: n + 99}[n == 1]),
	)
	if n == 1 {
		exec(t, src, `DELETE FROM pairs WHERE a = 'x' AND b = 2`)
	}
}

// TestSyncAppliesChangesMadeDuringAndAfterTheCopy changes the source while
// the copy is running, then again after it finished, and requires the
// target to end up the same as the source each time.
func TestSyncAppliesChangesMadeDuringAndAfterTheCopy(t *testing.T) {
	eachFollowPair(t, func(t *testing.T, src, dst testdb.Target) {
		createFollowTables(t, src, 30)
		opts := syncOpts(src, dst, 5)
		changed := false
		opts.Progress = func(p Progress) {
			if p.Table == "items" && p.Rows == 10 && !changed {
				changed = true
				changeRows(t, src, 1)
			}
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if !changed {
			t.Fatal("the source was never changed during the copy")
		}
		requireSame(t, src, dst, "items", "pairs")

		changeRows(t, src, 2)
		opts.Progress = nil
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		requireSame(t, src, dst, "items", "pairs")

		if err := Sync(context.Background(), opts); err != nil {
			t.Fatalf("a run with nothing new: %v", err)
		}
		requireSame(t, src, dst, "items", "pairs")

		if fam(src) == "sqlserver" {
			return // a table with change data capture cannot be truncated
		}
		truncate := `TRUNCATE TABLE pairs`
		if fam(src) == "sqlite" {
			truncate = `DELETE FROM pairs`
		}
		exec(t, src, `INSERT INTO pairs (a, b, v) VALUES ('gone', 1, 'before truncate')`, truncate,
			`INSERT INTO pairs (a, b, v) VALUES ('after', 1, 'after truncate')`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		requireSame(t, src, dst, "items", "pairs")
	})
}

// TestSyncFollowsChangesUntilCancelled runs Sync without Once, changes the
// source while it runs, and stops it with ctx; it must return nil, and a
// later run continues from where it stopped.
func TestSyncFollowsChangesUntilCancelled(t *testing.T) {
	eachFollowPair(t, func(t *testing.T, src, dst testdb.Target) {
		createFollowTables(t, src, 12)
		opts := syncOpts(src, dst, 3)
		opts.Once = false
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- Sync(ctx, opts) }()

		waitSame := func() {
			t.Helper()
			deadline := time.Now().Add(20 * time.Second)
			for {
				m := mismatch(t, src, dst, "items") + mismatch(t, src, dst, "pairs")
				if m == "" {
					return
				}
				select {
				case err := <-done:
					t.Fatalf("Sync returned early: %v", err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatal(m)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		waitForTable(t, dst, "pairs", done)
		changeRows(t, src, 1)
		waitSame()
		changeRows(t, src, 2)
		waitSame()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Sync after cancel: %v", err)
		}

		changeRows(t, src, 3)
		opts.Once = true
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		requireSame(t, src, dst, "items", "pairs")
	})
}

func waitForTable(t *testing.T, dst testdb.Target, name string, done chan error) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("Sync returned early: %v", err)
		default:
		}
		ctx := context.Background()
		e, err := open(ctx, dst.DB, dst.Dialect)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := tableExists(ctx, e, StateTable)
		var n int
		if err == nil && ok {
			err = e.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+quoteIdent(e.family, StateTable)+` WHERE done = `+map[bool]string{true: "1", false: "true"}[e.family != "postgres"]).Scan(&n)
		}
		e.conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		if n == 2 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("the copy of %s did not finish", name)
}

// TestSyncStopsWhenASyncedTableChangesShape drops a column of a table on
// the source while Sync follows it; Sync must stop and say which table to
// copy again.
func TestSyncStopsWhenASyncedTableChangesShape(t *testing.T) {
	for _, s := range followers {
		t.Run(s, func(t *testing.T) {
			src, dst := openSource(t, s), testdb.Open(t, "sqlite")
			createFollowTables(t, src, 3)
			opts := syncOpts(src, dst, 10)
			opts.Once = false
			done := make(chan error, 1)
			go func() { done <- Sync(context.Background(), opts) }()
			waitForTable(t, dst, "pairs", done)
			exec(t, src, `CREATE TABLE unrelated (id int PRIMARY KEY)`, `INSERT INTO pairs (a, b) VALUES ('q', 1)`)
			deadline := time.Now().Add(20 * time.Second)
			for mismatch(t, src, dst, "pairs") != "" {
				if time.Now().After(deadline) {
					t.Fatal("a table the job does not sync was created, and changes stopped arriving")
				}
				time.Sleep(100 * time.Millisecond)
			}
			exec(t, src, `ALTER TABLE items DROP COLUMN note`, `INSERT INTO items (id, name) VALUES (99, 'x')`)
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), "items changed on the source") {
					t.Fatalf("got %v, want an error naming items", err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("Sync did not stop after the table changed")
			}
		})
	}
}

func TestSyncRefusesAJobThatWasOnlyCopied(t *testing.T) {
	src, dst := testdb.Open(t, "mysql"), testdb.Open(t, "sqlite")
	createFollowTables(t, src, 3)
	if err := copyAll(t, src, dst, 10); err != nil {
		t.Fatal(err)
	}
	err := Sync(context.Background(), syncOpts(src, dst, 10))
	if err == nil || !strings.Contains(err.Error(), "copied without following changes") {
		t.Fatalf("got %v", err)
	}
	if err := Drop(context.Background(), Options{Target: dst.DB, TargetDialect: dst.Dialect}); err != nil {
		t.Fatal(err)
	}
	if err := Sync(context.Background(), syncOpts(src, dst, 10)); err != nil {
		t.Fatalf("after drop: %v", err)
	}
}

// TestSyncCarriesEveryTypeThroughChanges inserts, updates and deletes rows
// of every kind on the source after the copy, so that every value reaches
// the target through the change log rather than the copy.
func TestSyncCarriesEveryTypeThroughChanges(t *testing.T) {
	eachFollowPair(t, func(t *testing.T, src, dst testdb.Target) {
		createTypes(t, src)
		exec(t, src, `DELETE FROM types`)
		opts := syncOpts(src, dst, 4)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		kinds := map[string]kind{}
		for _, c := range typeCols {
			kinds[c.name] = c.kind
		}
		rows := typeRows()
		insertTypeRows(t, src, rows)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		checkRows(t, dst, "types", kinds, rows)

		// Every row takes the values of the next one, keeping its id.
		f := fam(src)
		var sets []string
		for i, c := range typeCols[1:] {
			sets = append(sets, quoteIdent(f, c.name)+" = "+placeholder(f, i+1))
		}
		update := "UPDATE types SET " + strings.Join(sets, ", ") + " WHERE id = " + placeholder(f, len(typeCols))
		shifted := make([]map[string]any, len(rows))
		for i := range rows {
			next := rows[(i+1)%len(rows)]
			shifted[i] = map[string]any{}
			var args []any
			for _, c := range typeCols[1:] {
				shifted[i][c.name] = next[c.name]
				v, err := bind(f, c.kind, next[c.name])
				if err != nil {
					t.Fatal(err)
				}
				if v == nil && c.kind == kindBytes {
					v = []byte(nil)
				}
				args = append(args, v)
			}
			shifted[i]["id"] = rows[i]["id"]
			if _, err := src.DB.Exec(update, append(args, rows[i]["id"])...); err != nil {
				t.Fatal(err)
			}
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		checkRows(t, dst, "types", kinds, shifted)

		exec(t, src, `DELETE FROM types WHERE id > 5`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		checkRows(t, dst, "types", kinds, shifted[:5])
	})
}

// keyTypes are primary key column types of each engine family that Sync
// must find again from the change log, with four values in SQL: three
// rows to start with and a key one of them is changed to.
var keyTypes = map[string][]struct{ typ, vals string }{
	"sqlite": {
		{"INTEGER", "-9223372036854775808, 0, 9223372036854775807, 7"},
		{"BIGINT", "-1, 0, 1, 7"},
		{"TEXT", "'', 'it''s', 'Ω 中文', 'z'"},
		{"VARCHAR(10)", "'a', 'A', 'a,b', 'b'"},
		{"BLOB", "x'', x'00ff', x'ffffffff', x'01'"},
		{"DECIMAL(10,2)", "-1.5, 0, 99999999.99, 2.25"},
		{"DOUBLE", "-1.5, 0, 1e300, 2.25"},
		{"BOOLEAN", "0, 1, NULL, NULL"},
		{"UUID", "'00000000-0000-0000-0000-000000000000', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '7c9e6679-7425-40de-944b-e07fc1f90ae7'"},
	},
	"sqlserver": {
		{"tinyint", "0, 128, 255, 7"},
		{"smallint", "-32768, 0, 32767, 7"},
		{"bigint", "-9223372036854775808, 0, 9223372036854775807, 7"},
		{"bit", "0, 1, NULL, NULL"},
		{"decimal(10,2)", "-1.50, 0.00, 99999999.99, 2.25"},
		{"money", "-922337203685477.5808, 0, 922337203685477.5807, 1.5"},
		{"varchar(20)", "'', 'it''s', 'x', 'y'"},
		{"nvarchar(20)", "N'', N'Ω 中文', N'é', N'z'"},
		{"char(5)", "'a', 'ab', 'abcde', 'b'"},
		{"nchar(3)", "N'中', N'中文', N'abc', N'b'"},
		{"varbinary(8)", "0x, 0x01, 0x0102, 0xff"},
		{"binary(4)", "0x00000001, 0x00ff00ff, 0xffffffff, 0x01000000"},
		{"uniqueidentifier", "'00000000-0000-0000-0000-000000000000', 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', 'FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF', '7C9E6679-7425-40DE-944B-E07FC1F90AE7'"},
		{"date", "'1000-01-01', '2024-02-29', '9999-12-31', '2026-12-09'"},
		{"datetime2(7)", "'1000-01-01 00:00:00', '2026-12-09 13:45:12.1234567', '9999-12-31 23:59:59.999999', '2000-01-01 00:00:00.5'"},
		{"datetime", "'1753-01-01 00:00:00', '2026-12-09 13:45:12.997', '9999-12-31 23:59:59.997', '2000-01-01 00:00:00.5'"},
		{"datetimeoffset(7)", "'1970-01-01 00:00:01 +00:00', '2026-12-09 13:45:12.1234567 +08:00', '9999-12-31 23:59:59.999999 +00:00', '2000-01-01 00:00:00.5 -05:00'"},
		{"time(7)", "'00:00:00', '12:34:56.5', '23:59:59.999999', '01:00:00'"},
	},
	"postgres": {
		{"smallint", "-32768, 0, 32767, 7"},
		{"bigint", "-9223372036854775808, 0, 9223372036854775807, 7"},
		{"numeric(10,2)", "-1.50, 0.00, 99999999.99, 2.25"},
		{"numeric", "-0.000001, 12345678901234567890.5, 1e20, 3"},
		{"varchar(20)", "'', 'Ω 中文', 'x', 'X'"},
		{"char(5)", "'a', 'ab', 'abcde', 'b'"},
		{"text", "'it''s', 'a,b', 'tab	end', 'z'"},
		{"bytea", `'\x', '\x00ff', '\xffffffff', '\x01'`},
		{"boolean", "false, true, NULL, NULL"},
		{"uuid", "'00000000-0000-0000-0000-000000000000', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '7c9e6679-7425-40de-944b-e07fc1f90ae7'"},
		{"date", "'1000-01-01', '2024-02-29', '9999-12-31', '2026-12-09'"},
		{"timestamp(6)", "'1000-01-01 00:00:00', '2026-12-09 13:45:12.123456', '9999-12-31 23:59:59.999999', '2000-01-01 00:00:00.5'"},
		{"timestamptz", "'1970-01-01 00:00:01+00', '2026-12-09 13:45:12.123456+08', '2038-01-19 03:14:07.999999+00', '2000-01-01 00:00:00.5-05'"},
		{"time(6)", "'00:00:00', '12:34:56.5', '23:59:59.999999', '01:00:00'"},
	},
	"mysql": {
		{"bigint unsigned", "0, 9223372036854775808, 18446744073709551615, 42"},
		{"tinyint unsigned", "0, 128, 255, 7"},
		{"mediumint unsigned", "0, 8388608, 16777215, 7"},
		{"mediumint", "-8388608, 0, 8388607, 7"},
		{"int", "-2147483648, 0, 2147483647, 7"},
		{"enum('a','b','it''s')", "'a', 'b', 'it''s', 'b'"},
		{"set('a','b','c')", "'a', 'a,c', 'b,c', 'c'"},
		{"bit(8)", "b'0', b'10100101', b'11111111', b'1'"},
		{"bit(1)", "b'0', b'1', NULL, NULL"},
		{"binary(4)", "x'00', x'00ff', x'ffffffff', x'01000000'"},
		{"varbinary(8)", "x'', x'01', x'0102', x'ff'"},
		{"char(5)", "'a', 'ab', 'abcde', 'b'"},
		{"varchar(20)", "'', 'Ω 中文', 'x', 'y'"},
		{"decimal(10,2)", "-1.50, 0.00, 99999999.99, 2.25"},
		{"date", "'1000-01-01', '2024-02-29', '9999-12-31', '2026-12-09'"},
		{"datetime(6)", "'1000-01-01 00:00:00', '2026-12-09 13:45:12.123456', '9999-12-31 23:59:59.999999', '2000-01-01 00:00:00.5'"},
		{"timestamp(6)", "'1970-01-01 00:00:01', '2026-12-09 13:45:12.123456', '2038-01-19 03:14:07.999999', '2000-01-01 00:00:00.5'"},
		{"time(6)", "'00:00:00', '12:34:56.5', '23:59:59.999999', '01:00:00'"},
		{"year", "1901, 2026, 2155, 2000"},
	},
}

// TestSyncFindsRowsByEveryKeyType changes rows of tables keyed by each
// type, including the key itself, and requires the target to follow.
func TestSyncFindsRowsByEveryKeyType(t *testing.T) {
	eachFollowPair(t, func(t *testing.T, src, dst testdb.Target) {
		var names []string
		for i, kt := range keyTypes[fam(src)] {
			name := fmt.Sprintf("k%02d", i)
			names = append(names, name)
			vals := splitSQLList(kt.vals)
			exec(t, src, fmt.Sprintf(`CREATE TABLE %s (k %s NOT NULL PRIMARY KEY, v int)`, name, kt.typ))
			for j, v := range vals[:3] {
				if v != "NULL" {
					exec(t, src, fmt.Sprintf(`INSERT INTO %s VALUES (%s, %d)`, name, v, j))
				}
			}
		}
		opts := syncOpts(src, dst, 5)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		for i, kt := range keyTypes[fam(src)] {
			vals := splitSQLList(kt.vals)
			name := names[i]
			exec(t, src, fmt.Sprintf(`UPDATE %s SET v = 10 WHERE k = %s`, name, vals[0]))
			if vals[3] == "NULL" {
				exec(t, src, fmt.Sprintf(`DELETE FROM %s WHERE k = %s`, name, vals[1]))
				continue
			}
			exec(t, src,
				fmt.Sprintf(`DELETE FROM %s WHERE k = %s`, name, vals[2]),
				fmt.Sprintf(`UPDATE %s SET k = %s WHERE k = %s`, name, vals[3], vals[1]),
				fmt.Sprintf(`INSERT INTO %s VALUES (%s, 20)`, name, vals[2]))
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		for i, kt := range keyTypes[fam(src)] {
			if m := mismatch(t, src, dst, names[i]); m != "" {
				t.Errorf("%s: %s", kt.typ, m)
			}
		}
	})
}

// splitSQLList splits "'a', 'b,c'" at the commas outside quotes.
func splitSQLList(s string) []string {
	var out []string
	in := false
	start := 0
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\'':
			in = !in
		case s[i] == ',' && !in:
			out = append(out, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	return append(out, strings.TrimSpace(s[start:]))
}

// TestSyncCarriesEngineSpecificTypesThroughChanges inserts the rows of
// each engine's own types after the copy, so they arrive as changes.
func TestSyncCarriesEngineSpecificTypesThroughChanges(t *testing.T) {
	for _, x := range exotics {
		for _, s := range x.sources {
			if !slices.Contains(followers, s) {
				continue
			}
			for _, d := range engines {
				t.Run(s+"_to_"+d, func(t *testing.T) {
					src, dst := openSource(t, s), testdb.Open(t, d)
					exec(t, src, x.setup[:len(x.setup)-1]...)
					opts := syncOpts(src, dst, 2)
					if err := Sync(context.Background(), opts); err != nil {
						t.Fatal(err)
					}
					exec(t, src, x.setup[len(x.setup)-1])
					if err := Sync(context.Background(), opts); err != nil {
						t.Fatal(err)
					}
					checkRows(t, dst, x.table, x.kinds, x.want)
				})
			}
		}
	}
}

// TestSyncStopsWhenASyncedTableIsRecreated drops a synced table on the
// source and creates it again, the same, while no sync runs: the rows it
// lost are in no change log, so the next run must refuse.
func TestSyncStopsWhenASyncedTableIsRecreated(t *testing.T) {
	for _, s := range followers {
		t.Run(s, func(t *testing.T) {
			src, dst := openSource(t, s), testdb.Open(t, "sqlite")
			createFollowTables(t, src, 3)
			opts := syncOpts(src, dst, 10)
			if err := Sync(context.Background(), opts); err != nil {
				t.Fatal(err)
			}
			exec(t, src, `DROP TABLE pairs`,
				`CREATE TABLE pairs (a varchar(20) NOT NULL, b int NOT NULL, v varchar(20), PRIMARY KEY (a, b))`,
				`INSERT INTO pairs (a, b, v) VALUES ('new', 1, 'after')`)
			err := Sync(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), "pairs was dropped or recreated") {
				t.Fatalf("got %v, want an error naming pairs", err)
			}
		})
	}
}

// TestSyncAddsColumnsTheSourceGains adds a column with a default to a table
// while Sync follows it: the target gets the column, the rows that already
// existed get the default the source filled in without logging a change,
// and changes keep flowing.
func TestSyncAddsColumnsTheSourceGains(t *testing.T) {
	for i, s := range followers {
		d := engines[(i+1)%len(engines)]
		t.Run(s+"_to_"+d, func(t *testing.T) { syncAddsColumns(t, openSource(t, s), testdb.Open(t, d)) })
	}
}

func syncAddsColumns(t *testing.T, src, dst testdb.Target) {
	createFollowTables(t, src, 3)
	opts := syncOpts(src, dst, 10)
	opts.Once = false
	var added atomic.Value
	opts.Progress = func(p Progress) {
		if len(p.Added) > 0 {
			added.Store(strings.Join(p.Added, ","))
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Sync(ctx, opts) }()
	waitForTable(t, dst, "pairs", done)
	add := `ALTER TABLE items ADD COLUMN extra varchar(20) NOT NULL DEFAULT 'd'`
	if fam(src) == "sqlserver" {
		add = `ALTER TABLE items ADD extra varchar(20) NOT NULL DEFAULT 'd'`
	}
	exec(t, src, add, `UPDATE items SET extra = 'e', qty = 7 WHERE id = 1`, `INSERT INTO items (id, name, extra) VALUES (99, 'x', 'n')`)
	deadline := time.Now().Add(60 * time.Second)
	for m := mismatch(t, src, dst, "items"); m != ""; m = mismatch(t, src, dst, "items") {
		select {
		case err := <-done:
			t.Fatalf("Sync stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the target did not catch up with the new column: %s", m)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if added.Load() != "extra" {
		t.Fatalf("Progress reported added columns %v, want extra", added.Load())
	}
	exec(t, src, `UPDATE items SET extra = 'later' WHERE id = 2`)
	deadline = time.Now().Add(30 * time.Second)
	for m := mismatch(t, src, dst, "items"); m != ""; m = mismatch(t, src, dst, "items") {
		select {
		case err := <-done:
			t.Fatalf("Sync stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("changes stopped after the column was added: %s", m)
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// SQL Server's change data capture does not capture a column added after a
// table's capture instance was created, so the table gets a new one, twice
// in a row, and changes to the new column keep arriving.
func TestSQLServerCapturesColumnsAddedWhileStopped(t *testing.T) {
	src, dst := openSource(t, "sqlserver"), testdb.Open(t, "sqlite")
	createFollowTables(t, src, 3)
	opts := syncOpts(src, dst, 10)
	if err := Sync(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	for i, col := range []string{"extra", "more"} {
		exec(t, src, `ALTER TABLE items ADD `+col+` int`, fmt.Sprintf(`INSERT INTO items (id, name, %s) VALUES (%d, 'x', 1)`, col, 90+i))
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		exec(t, src, `UPDATE items SET `+col+` = 5 WHERE id = 1`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if m := mismatch(t, src, dst, "items"); m != "" {
			t.Fatalf("after adding %s: %s", col, m)
		}
	}
	var n int
	if err := src.DB.QueryRow(`SELECT COUNT(*) FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('items')`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("items has %d capture instances (%v), want one", n, err)
	}
	if err := Drop(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	if left := leftovers(t, src); len(left) > 0 {
		t.Fatalf("drop left %v", left)
	}
}

// A column added while Sync was not running reaches the target on the next
// run, with the value the source gave the rows that already existed.
func TestSyncAddsColumnsAddedWhileStopped(t *testing.T) {
	alter := func(t *testing.T, src testdb.Target) {
		exec(t, src, `ALTER TABLE items ADD COLUMN extra varchar(20) NOT NULL DEFAULT 'd'`, `UPDATE items SET qty = 5 WHERE id = 2`)
	}
	for _, d := range engines {
		t.Run("sqlite_to_"+d, func(t *testing.T) {
			src, dst := openSource(t, "sqlite"), testdb.Open(t, d)
			createFollowTables(t, src, 3)
			opts := syncOpts(src, dst, 2)
			if err := Sync(context.Background(), opts); err != nil {
				t.Fatal(err)
			}
			alter(t, src)
			if err := Sync(context.Background(), opts); err != nil {
				t.Fatal(err)
			}
			if m := mismatch(t, src, dst, "items"); m != "" {
				t.Fatal(m)
			}
		})
	}
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := openSource(t, "sqlite")
		createFollowTables(t, src, 3)
		opts := docOpts(src, dst, 2)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		alter(t, src)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if m := docMismatch(t, src, dst, "items", opts); m != "" {
			t.Fatal(m)
		}
	})
}
