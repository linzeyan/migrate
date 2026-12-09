package migrate_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/internal/testdb"
)

// TestEveryCommandChecksTheMigrationsItIsAboutToRun: a migration whose
// statement 2 cannot run must be refused before statement 1 runs, by every
// command that would run it, and nothing else must be refused.
func TestEveryCommandChecksTheMigrationsItIsAboutToRun(t *testing.T) {
	ctx := context.Background()
	lintErr := func(t *testing.T, err error, want string) {
		t.Helper()
		var le *migrate.LintError
		if !errors.As(err, &le) || !strings.Contains(err.Error(), want) {
			t.Fatalf("want a LintError naming %q, got %v", want, err)
		}
	}
	good := file("CREATE TABLE a (id INT);", "DROP TABLE a;")
	badUp := file("CREATE TABLE b (id INT);\nVACUUM;", "DROP TABLE b;")
	badDown := file("CREATE TABLE c (id INT);", "DROP TABLE c;\nVACUUM;")

	t.Run("up", func(t *testing.T) {
		tg := testdb.Open(t, "sqlite")
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good, "2_b.sql": badUp})
		_, err := m.Up(ctx, 0)
		lintErr(t, err, "2_b.sql: up statement 2: error: VACUUM cannot run inside a transaction")
		if tableExists(t, tg, "a") || tableExists(t, tg, "b") {
			t.Fatal("nothing may run when a pending migration has an error")
		}
		if _, err := m.Up(ctx, 1); err != nil {
			t.Fatalf("--step 1 runs only 1_a, which is fine: %v", err)
		}
	})
	t.Run("rollback and reset", func(t *testing.T) {
		tg := testdb.Open(t, "sqlite")
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good, "2_c.sql": badDown})
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		_, err := m.Rollback(ctx, 0)
		lintErr(t, err, "2_c.sql: down statement 2")
		_, err = m.Reset(ctx)
		lintErr(t, err, "2_c.sql: down statement 2")
		if !tableExists(t, tg, "c") {
			t.Fatal("the refused rollback must leave c in place")
		}
		_, err = m.Redo(ctx)
		lintErr(t, err, "2_c.sql: down statement 2")
	})
	t.Run("redo checks the up it would run again", func(t *testing.T) {
		tg := testdb.Open(t, "sqlite")
		if _, err := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good}).Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);\nVACUUM;", "DROP TABLE a;")})
		_, err := m.Redo(ctx)
		lintErr(t, err, "1_a.sql: up statement 2")
		if !tableExists(t, tg, "a") {
			t.Fatal("redo must not roll back a migration it cannot apply again")
		}
	})
	t.Run("refresh and fresh", func(t *testing.T) {
		tg := testdb.Open(t, "sqlite")
		if _, err := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good}).Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good, "2_b.sql": badUp})
		_, err := m.Refresh(ctx)
		lintErr(t, err, "2_b.sql: up statement 2")
		_, err = m.Fresh(ctx)
		lintErr(t, err, "2_b.sql: up statement 2")
		if !tableExists(t, tg, "a") {
			t.Fatal("refresh and fresh must not drop anything when they cannot apply everything again")
		}
	})
	t.Run("script", func(t *testing.T) {
		tg := testdb.Open(t, "sqlite")
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": good, "2_b.sql": badUp})
		var out bytes.Buffer
		lintErr(t, m.WriteScript(&out, m.Migrations(), migrate.DirUp), "2_b.sql")
		if out.Len() != 0 {
			t.Fatalf("a refused script must write nothing: %q", out.String())
		}
	})
}

func TestUpLogsWarningsAndRunsAnyway(t *testing.T) {
	tg := testdb.Open(t, "sqlite")
	var log bytes.Buffer
	m, err := migrate.New(tg.DB, tg.Dialect, fstest.MapFS{"1_a.sql": file("PRAGMA foreign_keys = ON;\nCREATE TABLE a (id INT);", "DROP TABLE a;")},
		migrate.Config{Log: &log})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Up(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(log.String(), "1_a.sql: up statement 1: warning: PRAGMA foreign_keys does nothing inside a transaction") || !tableExists(t, tg, "a") {
		t.Fatalf("log: %q", log.String())
	}
}
