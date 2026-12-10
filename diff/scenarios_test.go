package diff_test

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/diff"
	"github.com/linzeyan/migrate/internal/testdb"
)

func TestDevDatabaseContentIsLeftAloneAndIgnored(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Dialect == migrate.SQLite {
			t.Skip("SQLite uses temporary files, not the dev database")
		}
		testdb.MustExec(t, tg.DB, `CREATE TABLE precious (id INT)`)
		testdb.MustExec(t, tg.DB, `INSERT INTO precious (id) VALUES (42)`)
		fsys := fstest.MapFS{"1_users.sql": {Data: []byte(base)}}
		plan, err := diff.Generate(context.Background(),
			diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, fsys).Migrations()},
			diff.FromSQL("CREATE TABLE users (id INT PRIMARY KEY);"))
		if err != nil {
			t.Fatal(err)
		}
		if !plan.Empty() {
			t.Fatalf("tables already in the dev database must not leak into the comparison: %q", plan.Up)
		}
		var n int
		if err := tg.DB.QueryRow(`SELECT id FROM precious`).Scan(&n); err != nil || n != 42 {
			t.Fatalf("the dev database's own data must survive: %d %v", n, err)
		}
	})
}

func TestReplayAndTargetErrorsNameTheirSource(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		broken := fstest.MapFS{"7_broken.sql": {Data: []byte("-- +migrate Up\nCREATE TABLE (oops;\n")}}
		_, err := diff.Generate(ctx, diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, broken).Migrations()}, diff.FromSQL(desired))
		if err == nil || !strings.Contains(err.Error(), "7_broken") {
			t.Fatalf("a migration that fails on replay must be named: %v", err)
		}
		ok := fstest.MapFS{"1_users.sql": {Data: []byte(base)}}
		_, err = diff.Generate(ctx, diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, ok).Migrations()}, diff.FromSQL("CREATE TABLE (oops;"))
		if err == nil || !strings.Contains(err.Error(), "desired schema") {
			t.Fatalf("a broken schema file must be reported as such: %v", err)
		}
	})
}

func TestRicherSchemaChangesRoundTrip(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{"1_init.sql": {Data: []byte(`-- +migrate Up
CREATE TABLE authors (id INT PRIMARY KEY, name VARCHAR(50) NOT NULL);
CREATE TABLE books (id INT PRIMARY KEY, title VARCHAR(100) NOT NULL, author_id INT NOT NULL);
CREATE INDEX books_title ON books (title);
-- +migrate Down
DROP TABLE books;
DROP TABLE authors;
`)}}
		target := `
CREATE TABLE authors (id INT PRIMARY KEY, name VARCHAR(200) NOT NULL, bio TEXT);
CREATE TABLE books (
  id INT PRIMARY KEY,
  title VARCHAR(100) NOT NULL,
  author_id INT NOT NULL,
  pages INT NOT NULL DEFAULT 0,
  CONSTRAINT books_author_fk FOREIGN KEY (author_id) REFERENCES authors (id),
  CONSTRAINT books_pages_ck CHECK (pages >= 0)
);
CREATE UNIQUE INDEX books_author_title ON books (author_id, title);
`
		opts := func() diff.Options {
			return diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, fsys).Migrations()}
		}
		plan, err := diff.Generate(ctx, opts(), diff.FromSQL(target))
		if err != nil {
			t.Fatal(err)
		}
		file := plan.File()
		fsys["2_change.sql"] = &fstest.MapFile{Data: []byte(file)}
		m := migrations(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatalf("generated file does not apply:\n%s\n%v", file, err)
		}
		testdb.MustExec(t, tg.DB, `INSERT INTO authors (id, name) VALUES (1, 'a')`)
		if _, err := tg.DB.Exec(`INSERT INTO books (id, title, author_id, pages) VALUES (1, 't', 1, -1)`); err == nil && tg.Name != "tidb" {
			t.Error("the CHECK constraint from the schema file is missing in the database")
		}
		if tg.Dialect == migrate.SQLite {
			var n int
			if err := tg.DB.QueryRow(`SELECT COUNT(*) FROM pragma_foreign_key_list('books')`).Scan(&n); err != nil || n != 1 {
				t.Errorf("the foreign key from the schema file is missing: %d %v", n, err)
			}
		} else if _, err := tg.DB.Exec(`INSERT INTO books (id, title, author_id) VALUES (2, 't', 99)`); err == nil {
			t.Error("the foreign key from the schema file is missing in the database")
		}
		testdb.MustExec(t, tg.DB, `DELETE FROM books`)
		testdb.MustExec(t, tg.DB, `DELETE FROM authors`)
		again, err := diff.Generate(ctx, opts(), diff.FromSQL(target))
		if err != nil || !again.Empty() {
			t.Fatalf("schemas must match after applying; left over: %q %v\nfile:\n%s", again.Up, err, file)
		}
		if _, err := m.Rollback(ctx, 1); err != nil {
			t.Fatalf("generated Down does not apply:\n%s\n%v", file, err)
		}
	})
}

func TestObjectsDiffCannotWriteAreCalledOut(t *testing.T) {
	objects := map[string][2]string{
		"postgres":    {"CREATE SEQUENCE invoice_no", "sequence invoice_no"},
		"cockroachdb": {"CREATE SEQUENCE invoice_no", "sequence invoice_no"},
		"mysql":       {"CREATE EVENT cleanup ON SCHEDULE EVERY 1 DAY DO DELETE FROM users", "event cleanup"},
		"mariadb":     {"CREATE EVENT cleanup ON SCHEDULE EVERY 1 DAY DO DELETE FROM users", "event cleanup"},
		"sqlserver":   {"CREATE SEQUENCE invoice_no", "sequence invoice_no"},
	}
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		obj, ok := objects[tg.Name]
		if !ok {
			t.Skip(tg.Name + " has no object diff leaves out")
		}
		fsys := fstest.MapFS{"1_users.sql": {Data: []byte(base)}}
		batch := "\n"
		if tg.Dialect == migrate.SQLServer {
			batch = "\nGO\n"
		}
		plan, err := diff.Generate(context.Background(),
			diff.Options{Dialect: tg.Dialect, Dev: tg.DB, Migrations: migrations(t, tg, fsys).Migrations()},
			diff.FromSQL("CREATE TABLE users (id INT PRIMARY KEY);"+batch+obj[0]+";\n"))
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Warnings) != 1 || !strings.Contains(plan.Warnings[0], obj[1]) {
			t.Fatalf("an object diff cannot write must be called out, not silently ignored: %q", plan.Warnings)
		}
	})
}
