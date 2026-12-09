package migrate_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/internal/testdb"
)

func file(up, down string) *fstest.MapFile {
	s := "-- +migrate Up\n" + up + "\n"
	if down != "-" {
		s += "-- +migrate Down\n" + down + "\n"
	}
	return &fstest.MapFile{Data: []byte(s)}
}

func newMigrator(t *testing.T, tg testdb.Target, fsys fstest.MapFS) *migrate.Migrator {
	t.Helper()
	m, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func tableExists(t *testing.T, tg testdb.Target, name string) bool {
	t.Helper()
	_, err := tg.DB.Exec(`SELECT 1 FROM ` + name + ` WHERE 1 = 0`)
	return err == nil
}

func versions(rs []migrate.Result) []int64 {
	var out []int64
	for _, r := range rs {
		out = append(out, r.Version)
	}
	return out
}

func eq(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestRollbackUndoesOnlyTheLastBatch(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
		}
		res, err := newMigrator(t, tg, fsys).Up(ctx, 0)
		if err != nil || !eq(versions(res), []int64{1, 2}) {
			t.Fatalf("first up: %v %v", versions(res), err)
		}
		res, err = newMigrator(t, tg, fsys).Up(ctx, 0)
		if err != nil || len(res) != 0 {
			t.Fatalf("second up must be a no-op: %v %v", versions(res), err)
		}

		fsys["3_c.sql"] = file("CREATE TABLE c (id INT);", "DROP TABLE c;")
		m := newMigrator(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		res, err = m.Rollback(ctx, 0)
		if err != nil || !eq(versions(res), []int64{3}) {
			t.Fatalf("rollback must revert batch 2 only, got %v %v", versions(res), err)
		}
		if !tableExists(t, tg, "a") || !tableExists(t, tg, "b") || tableExists(t, tg, "c") {
			t.Fatal("tables do not match batch 1")
		}
		res, err = m.Rollback(ctx, 0)
		if err != nil || !eq(versions(res), []int64{2, 1}) {
			t.Fatalf("second rollback must revert batch 1 newest first, got %v %v", versions(res), err)
		}
	})
}

func TestStepLimitsUpAndRollback(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		m := newMigrator(t, tg, fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
			"3_c.sql": file("CREATE TABLE c (id INT);", "DROP TABLE c;"),
		})
		if res, err := m.Up(ctx, 2); err != nil || !eq(versions(res), []int64{1, 2}) {
			t.Fatalf("up --step 2: %v %v", versions(res), err)
		}
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if res, err := m.Rollback(ctx, 2); err != nil || !eq(versions(res), []int64{3, 2}) {
			t.Fatalf("rollback --step 2 crosses batches newest first: %v %v", versions(res), err)
		}
	})
}

func nonTransactionalDDL(tg testdb.Target) bool {
	switch tg.Name {
	case "mysql", "mariadb", "tidb", "singlestore", "cockroachdb":
		return true
	}
	return false
}

func stmtSep(tg testdb.Target) string {
	if tg.Name == "sqlserver" {
		return "\nGO\n"
	}
	return "\n"
}

func TestFailedMigrationLeavesNothingBehindAndCanBeRetried(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);"+stmtSep(tg)+"CREATE TABLE broken (id INT;", "DROP TABLE a;"),
		}
		_, err := newMigrator(t, tg, fsys).Up(ctx, 0)
		var me *migrate.MigrationError
		if !errors.As(err, &me) {
			t.Fatalf("want *MigrationError, got %v", err)
		}
		if me.Statement != 2 || me.Total != 2 || me.Version != 1 {
			t.Errorf("error must point at statement 2 of 2 in version 1: %+v", me)
		}
		if rows, _ := newMigrator(t, tg, fsys).Status(ctx); rows[0].State != migrate.Pending {
			t.Fatal("a failed migration must not be recorded")
		}
		if nonTransactionalDDL(tg) {
			if !me.Partial || !strings.Contains(err.Error(), "statements 1-1 may be applied") {
				t.Fatalf("the error must warn that statement 1 was committed implicitly: %v", err)
			}
			if !tableExists(t, tg, "a") {
				t.Fatal("expected MySQL to keep the implicitly committed table")
			}
			testdb.MustExec(t, tg.DB, "DROP TABLE a")
		} else {
			if me.Partial {
				t.Errorf("transactional failure reported as partial: %v", err)
			}
			if tableExists(t, tg, "a") {
				t.Fatal("statement 1 must be rolled back with the failed migration")
			}
		}

		fsys["1_a.sql"] = file("CREATE TABLE a (id INT);", "DROP TABLE a;")
		if res, err := newMigrator(t, tg, fsys).Up(ctx, 0); err != nil || len(res) != 1 {
			t.Fatalf("after fixing the file a plain up must succeed (no dirty state): %v %v", versions(res), err)
		}
	})
}

func TestGoMigrationsShareOrderBatchesAndTransactions(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_items.sql": file("CREATE TABLE items (id INT);", "DROP TABLE items;"),
			"3_more.sql":  file("CREATE TABLE more_items (id INT);", "DROP TABLE more_items;"),
		}
		var order []string
		seed := migrate.GoMigration{
			Version: 2, Name: "seed",
			Up: func(ctx context.Context, db migrate.Execer) error {
				order = append(order, "seed")
				_, err := db.ExecContext(ctx, `INSERT INTO items (id) VALUES (1)`)
				return err
			},
		}
		fail := migrate.GoMigration{
			Version: 4, Name: "fail",
			Up: func(ctx context.Context, db migrate.Execer) error {
				if _, err := db.ExecContext(ctx, `INSERT INTO items (id) VALUES (2)`); err != nil {
					return err
				}
				return errors.New("boom")
			},
		}
		m, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{Go: []migrate.GoMigration{seed, fail}})
		if err != nil {
			t.Fatal(err)
		}
		res, err := m.Up(ctx, 0)
		if !eq(versions(res), []int64{1, 2, 3}) || err == nil || !strings.Contains(err.Error(), "4_fail: boom") {
			t.Fatalf("go migration must run in version order and report its error: %v %v", versions(res), err)
		}
		var n int
		if err := tg.DB.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&n); err != nil || n != 1 {
			t.Fatalf("the failed Go migration's insert must be rolled back with its transaction: n=%d %v", n, err)
		}
		if _, err := m.Rollback(ctx, 0); err == nil {
			t.Fatal("a Go migration without Down is irreversible; rollback must refuse")
		}

		if _, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{Go: []migrate.GoMigration{{Version: 1, Name: "dup", Up: seed.Up}}}); err == nil {
			t.Fatal("a Go migration may not reuse a .sql version")
		}
	})
}

func TestRollbackRefusesIrreversibleBeforeTouchingAnything(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		m := newMigrator(t, tg, fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "-"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
		})
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Rollback(ctx, 0); err == nil || !strings.Contains(err.Error(), "no \"-- +migrate Down\"") {
			t.Fatalf("want irreversible error, got %v", err)
		}
		if !tableExists(t, tg, "b") {
			t.Fatal("b was rolled back even though the batch could not be fully reverted")
		}
	})
}

func TestStatusFlagsModifiedMissingAndOutOfOrder(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"3_c.sql": file("CREATE TABLE c (id INT);", "DROP TABLE c;"),
			"4_d.sql": file("CREATE TABLE d (id INT);", "DROP TABLE d;"),
		}
		if _, err := newMigrator(t, tg, fsys).Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		fsys["1_a.sql"] = file("CREATE TABLE a (id BIGINT);", "DROP TABLE a;")
		delete(fsys, "4_d.sql")
		fsys["2_b.sql"] = file("CREATE TABLE b (id INT);", "DROP TABLE b;")

		rows, err := newMigrator(t, tg, fsys).Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got := map[int64]migrate.Status{}
		for _, r := range rows {
			got[r.Version] = r
		}
		if r := got[1]; r.State != migrate.Applied || !r.Modified || r.Batch != 1 || r.AppliedAt.IsZero() {
			t.Errorf("1: %+v", r)
		}
		if r := got[2]; r.State != migrate.Pending || !r.OutOfOrder {
			t.Errorf("2: %+v", r)
		}
		if r := got[3]; r.State != migrate.Applied || r.Modified {
			t.Errorf("3: %+v", r)
		}
		if r := got[4]; r.State != migrate.Missing || r.Name != "d" {
			t.Errorf("4: %+v", r)
		}

		res, err := newMigrator(t, tg, fsys).Up(ctx, 0)
		if err != nil || !eq(versions(res), []int64{2}) {
			t.Fatalf("up must apply the out-of-order migration: %v %v", versions(res), err)
		}
	})
}

func TestFreshRefreshRedo(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a_parent (id INT PRIMARY KEY);", "DROP TABLE a_parent;"),
			"2_b.sql": file("CREATE TABLE b (id INT REFERENCES a_parent(id));", "DROP TABLE b;"),
		}
		m := newMigrator(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := tg.DB.Exec(`CREATE TABLE stray (id INT)`); err != nil {
			t.Fatal(err)
		}

		res, err := m.Redo(ctx)
		if err != nil || len(res) != 2 || res[0].Direction != migrate.DirDown || res[1].Version != 2 {
			t.Fatalf("redo: %+v %v", res, err)
		}

		res, err = m.Refresh(ctx)
		if err != nil || len(res) != 4 {
			t.Fatalf("refresh: %+v %v", res, err)
		}
		if !tableExists(t, tg, "stray") {
			t.Fatal("refresh only runs Down sections; it must not drop unrelated tables")
		}

		res, err = m.Fresh(ctx)
		if err != nil || !eq(versions(res), []int64{1, 2}) {
			t.Fatalf("fresh: %v %v", versions(res), err)
		}
		if tableExists(t, tg, "stray") {
			t.Fatal("fresh must drop every table")
		}
		rows, err := m.Status(ctx)
		if err != nil || len(rows) != 2 || rows[0].Batch != 1 {
			t.Fatalf("fresh must restart batches at 1: %+v %v", rows, err)
		}
	})
}

func TestConcurrentUpAppliesEachMigrationOnce(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
			"3_c.sql": file("CREATE TABLE c (id INT);", "DROP TABLE c;"),
		}
		const runners = 4
		var wg sync.WaitGroup
		errs := make([]error, runners)
		counts := make([]int, runners)
		for i := range runners {
			wg.Go(func() {
				res, err := newMigrator(t, tg, fsys).Up(ctx, 0)
				errs[i], counts[i] = err, len(res)
			})
		}
		wg.Wait()
		total := 0
		for i := range runners {
			if errs[i] != nil {
				t.Errorf("runner %d: %v", i, errs[i])
			}
			total += counts[i]
		}
		if total != 3 {
			t.Fatalf("migrations applied %d times in total, want 3", total)
		}
	})
}

func TestNoTransactionRunsOutsideATransaction(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Name != "postgres" {
			t.Skip("CREATE INDEX CONCURRENTLY is PostgreSQL-only")
		}
		ctx := context.Background()
		m := newMigrator(t, tg, fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_idx.sql": {Data: []byte("-- +migrate Up\n-- +migrate NoTransaction\nCREATE INDEX CONCURRENTLY a_id ON a (id);\n" +
				"-- +migrate Down\n-- +migrate NoTransaction\nDROP INDEX CONCURRENTLY a_id;\n")},
		})
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Rollback(ctx, 0); err != nil {
			t.Fatal(err)
		}
	})
}

func TestInvalidTableName(t *testing.T) {
	if _, err := migrate.New(nil, migrate.SQLite, fstest.MapFS{}, migrate.Config{Table: "x; DROP TABLE y"}); err == nil {
		t.Fatal("table name is spliced into SQL and must be validated")
	}
}
