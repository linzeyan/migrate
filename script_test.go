package migrate_test

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/internal/testdb"
)

func migVersions(migs []*migrate.Migration) []int64 {
	var out []int64
	for _, m := range migs {
		out = append(out, m.Version)
	}
	return out
}

func script(t *testing.T, m *migrate.Migrator, migs []*migrate.Migration, dir migrate.Direction) string {
	t.Helper()
	var b strings.Builder
	if err := m.WriteScript(&b, migs, dir); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func statusOf(t *testing.T, tg testdb.Target, fsys fstest.MapFS) map[int64]migrate.Status {
	t.Helper()
	rows, err := newMigrator(t, tg, fsys).Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]migrate.Status{}
	for _, r := range rows {
		out[r.Version] = r
	}
	return out
}

func TestPlanningChangesNothing(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
			"3_c.sql": file("CREATE TABLE c (id INT);", "DROP TABLE c;"),
		}
		m := newMigrator(t, tg, fsys)
		plan, err := m.PlanUp(ctx, 0)
		if err != nil || !eq(migVersions(plan), []int64{1, 2, 3}) {
			t.Fatalf("on an empty database everything is pending: %v %v", migVersions(plan), err)
		}
		if tableExists(t, tg, migrate.DefaultTable) {
			t.Fatal("planning must not create the history table")
		}
		if _, err := m.Up(ctx, 1); err != nil {
			t.Fatal(err)
		}
		if plan, err := m.PlanUp(ctx, 1); err != nil || !eq(migVersions(plan), []int64{2}) {
			t.Fatalf("--step 1 plans one migration: %v %v", migVersions(plan), err)
		}
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		plan, err = m.PlanRollback(ctx, 0)
		if err != nil || !eq(migVersions(plan), []int64{3, 2}) {
			t.Fatalf("rollback plans the last batch, newest first: %v %v", migVersions(plan), err)
		}
		down := script(t, m, plan, migrate.DirDown)
		if i, j := strings.Index(down, "WHERE version = 3"), strings.Index(down, "WHERE version = 2"); i < 0 || j < i {
			t.Fatalf("the down script must remove 3 before 2:\n%s", down)
		}
		for v, s := range statusOf(t, tg, fsys) {
			if s.State != migrate.Applied {
				t.Errorf("%d is %s after planning; planning must not run anything", v, s.State)
			}
		}
		if !tableExists(t, tg, "c") {
			t.Error("planning a rollback must not drop anything")
		}
	})
}

// TestScriptsRunInTheEnginesOwnClient hands the generated scripts to psql,
// mysql, sqlcmd, sqlite3 and cockroach sql, the way a DBA without migrate
// would run them, and checks that migrate then sees exactly that history.
func TestScriptsRunInTheEnginesOwnClient(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fixed := evolutionFiles(tg, false)
		released := fstest.MapFS{}
		for name, f := range fixed {
			if name < "20260400000000" {
				released[name] = f
			}
		}
		run := func(fsys fstest.MapFS, dir migrate.Direction) (string, error) {
			t.Helper()
			m := newMigrator(t, tg, fsys)
			plan := m.PlanUp
			if dir == migrate.DirDown {
				plan = m.PlanRollback
			}
			migs, err := plan(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			return tg.RunScript(t, script(t, m, migs, dir))
		}

		if out, err := run(released, migrate.DirUp); err != nil {
			t.Fatalf("the script for the first three versions failed in the client: %v\n%s", err, out)
		}
		for v, s := range statusOf(t, tg, released) {
			if s.State != migrate.Applied || s.Batch != 1 || s.Modified {
				t.Fatalf("%d after the script: %+v; want applied, batch 1, unmodified", v, s)
			}
		}
		for _, q := range []string{
			`INSERT INTO users (id, full_name, email, phone) VALUES (1, 'Ada Lovelace', 'ada@example.com', '0911')`,
			`INSERT INTO users (id, full_name, email, phone) VALUES (2, 'Alan Turing', 'alan@example.com', '0911')`,
			`INSERT INTO users (id, full_name, email, phone) VALUES (3, 'Grace Brewster Hopper', NULL, NULL)`,
			`INSERT INTO orders (id, user_id, amount_cents, memo) VALUES (10, 1, 1999, 'first')`,
			`INSERT INTO orders (id, user_id, amount_cents, memo) VALUES (11, 2, 250, NULL)`,
			`INSERT INTO tags (id, order_id, label) VALUES (100, 10, 'gift')`,
		} {
			testdb.MustExec(t, tg.DB, q)
		}
		v3 := v3Data(t, tg)

		if out, err := run(evolutionFiles(tg, true), migrate.DirUp); err == nil {
			t.Fatalf("the client must stop at the duplicate phone:\n%s", out)
		}
		st := statusOf(t, tg, fixed)
		if st[20260401000000].State != migrate.Applied || st[20260401000000].Batch != 2 || st[20260501000000].State != migrate.Pending {
			t.Fatalf("after the failed script the first migration is applied in batch 2 and the second pending: %+v", st)
		}
		if nonTransactionalDDL(tg) {
			testdb.MustExec(t, tg.DB, `DROP TABLE user_contacts`)
		} else if tableExists(t, tg, "user_contacts") {
			t.Fatal("the failed migration's transaction must be rolled back by the client")
		}

		if out, err := run(fixed, migrate.DirDown); err != nil {
			t.Fatalf("the rollback script failed: %v\n%s", err, out)
		}
		if got := v3Data(t, tg); got != v3 {
			t.Fatalf("the rollback script must restore the third version's data:\nwant\n%s\ngot\n%s", v3, got)
		}

		if out, err := run(fixed, migrate.DirUp); err != nil {
			t.Fatalf("the fixed script failed: %v\n%s", err, out)
		}
		checkLatest(t, tg)
		if res, err := newMigrator(t, tg, fixed).Rollback(ctx, 0); err != nil || len(res) != 2 {
			t.Fatalf("migrate must roll back what the script applied, as one batch: %v %v", versions(res), err)
		}
		if got := v3Data(t, tg); got != v3 {
			t.Fatalf("after rolling back the scripted batch:\nwant\n%s\ngot\n%s", v3, got)
		}
	})
}
