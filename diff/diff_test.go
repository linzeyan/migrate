package diff_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/diff"
	"github.com/linzeyan/migrate/internal/testdb"
)

const base = `-- +migrate Up
CREATE TABLE users (id INT PRIMARY KEY);
-- +migrate Down
DROP TABLE users;
`

const desired = `
CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL);
CREATE TABLE posts (id INT PRIMARY KEY, user_id INT NOT NULL);
`

func migrations(t *testing.T, tg testdb.Target, fsys fstest.MapFS) *migrate.Migrator {
	t.Helper()
	m, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestGeneratedMigrationReachesTheDesiredSchemaAndBack(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{"1_users.sql": {Data: []byte(base)}}
		opts := func() diff.Options {
			return diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, fsys).Migrations()}
		}

		plan, err := diff.Generate(ctx, opts(), diff.FromSQL(desired))
		if tg.Dialect == migrate.SQLServer || tg.Dialect == migrate.SingleStore {
			if !errors.Is(err, diff.ErrUnsupported) {
				t.Fatalf("SQL Server must be refused clearly, got %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if plan.Empty() {
			t.Fatal("a missing column and table must produce a plan")
		}
		file := plan.File()
		if !strings.Contains(strings.ToLower(file), "posts") || !strings.Contains(strings.ToLower(file), "email") {
			t.Fatalf("plan misses a change:\n%s", file)
		}
		if strings.Contains(file, migrate.DefaultTable) {
			t.Fatalf("the history table must not be part of the diff:\n%s", file)
		}
		if strings.Contains(file, "migrate_dev_") {
			t.Fatalf("scratch schema names must not leak into the file:\n%s", file)
		}

		fsys["2_generated.sql"] = &fstest.MapFile{Data: []byte(file)}
		m := migrations(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatalf("generated file does not apply:\n%s\n%v", file, err)
		}
		again, err := diff.Generate(ctx, opts(), diff.FromSQL(desired))
		if err != nil || !again.Empty() {
			t.Fatalf("after the generated migration the schemas must match; still: %v %v", again, err)
		}
		if _, err := m.Rollback(ctx, 1); err != nil {
			t.Fatalf("generated Down does not apply:\n%s\n%v", file, err)
		}
		delete(fsys, "2_generated.sql")
		fromLive, err := diff.Generate(ctx, opts(), diff.FromDB(tg.DB))
		if err != nil || !fromLive.Empty() {
			t.Fatalf("Down must restore the schema the old migrations produce; still: %v %v", fromLive, err)
		}
	})
}

func TestFromDBPicksUpHandMadeChanges(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Dialect == migrate.SQLServer || tg.Dialect == migrate.SingleStore {
			t.Skip("diff does not support " + tg.Name)
		}
		ctx := context.Background()
		fsys := fstest.MapFS{"1_users.sql": {Data: []byte(base)}}
		m := migrations(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		opts := diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: m.Migrations()}
		plan, err := diff.Generate(ctx, opts, diff.FromDB(tg.DB))
		if err != nil || !plan.Empty() {
			t.Fatalf("an up-to-date database must give an empty plan (history table ignored): %v %v", plan, err)
		}

		testdb.MustExec(t, tg.DB, `CREATE TABLE audit (id INT PRIMARY KEY)`)
		plan, err = diff.Generate(ctx, opts, diff.FromDB(tg.DB))
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Up) != 1 || !strings.Contains(strings.ToLower(plan.Up[0]), "audit") {
			t.Fatalf("want one statement creating audit, got %q", plan.Up)
		}
		if !strings.Contains(strings.ToUpper(strings.Join(plan.Down, "\n")), "DROP TABLE") {
			t.Fatalf("down must drop audit, got %q", plan.Down)
		}
	})
}
