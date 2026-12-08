package migrate_test

import (
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/linzeyan/migrate"
)

func TestParseSplitsStatementsAndSections(t *testing.T) {
	src := `-- leading comment is fine
-- +migrate Up
CREATE TABLE a (id INT);
CREATE TABLE b (
  id INT
);
-- +migrate StatementBegin
CREATE FUNCTION f() RETURNS INT AS $$
BEGIN
  RETURN 1;
END;
$$ LANGUAGE plpgsql;
-- +migrate StatementEnd

-- +migrate Down
-- +migrate NoTransaction
DROP TABLE b;
DROP TABLE a;
`
	m, err := migrate.Parse(src, migrate.Postgres)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(m.Up.Statements); got != 3 {
		t.Fatalf("up statements = %d, want 3: %q", got, m.Up.Statements)
	}
	if !strings.Contains(m.Up.Statements[2], "RETURN 1;") || !strings.HasSuffix(m.Up.Statements[2], "plpgsql;") {
		t.Errorf("function body was split: %q", m.Up.Statements[2])
	}
	if m.Up.NoTransaction {
		t.Error("Up must stay transactional when only Down says NoTransaction")
	}
	if m.Down == nil || !m.Down.NoTransaction || len(m.Down.Statements) != 2 {
		t.Fatalf("down = %+v", m.Down)
	}
}

func TestParseWithoutDownIsIrreversible(t *testing.T) {
	m, err := migrate.Parse("-- +migrate Up\nSELECT 1;\n", migrate.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	if m.Down != nil {
		t.Fatal("a file without a Down section must have Down == nil so rollback refuses it")
	}
	m, err = migrate.Parse("-- +migrate Up\nSELECT 1;\n-- +migrate Down\n", migrate.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	if m.Down == nil || len(m.Down.Statements) != 0 {
		t.Fatal("an empty Down section is an explicit no-op, not irreversible")
	}
}

func TestParseChecksumIgnoresLineEndings(t *testing.T) {
	a, _ := migrate.Parse("-- +migrate Up\nSELECT 1;\n", migrate.SQLite)
	b, _ := migrate.Parse("-- +migrate Up\r\nSELECT 1;\r\n", migrate.SQLite)
	c, _ := migrate.Parse("-- +migrate Up\nSELECT 2;\n", migrate.SQLite)
	if a.Checksum != b.Checksum {
		t.Error("a checkout with CRLF must not look modified")
	}
	if a.Checksum == c.Checksum {
		t.Error("a content change must change the checksum")
	}
}

func TestParseErrors(t *testing.T) {
	cases := map[string]string{
		"sql before up":     "CREATE TABLE a (id INT);\n-- +migrate Up\n",
		"missing up":        "-- just a comment\n",
		"down before up":    "-- +migrate Down\n-- +migrate Up\n",
		"two ups":           "-- +migrate Up\n-- +migrate Up\n",
		"unknown directive": "-- +migrate Up\n-- +migrate Sideways\n",
		"unclosed block":    "-- +migrate Up\n-- +migrate StatementBegin\nSELECT 1;\n",
		"stray end":         "-- +migrate Up\n-- +migrate StatementEnd\n",
	}
	for name, src := range cases {
		if _, err := migrate.Parse(src, migrate.SQLite); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestLoadSortsAndRejectsBadNames(t *testing.T) {
	up := []byte("-- +migrate Up\nSELECT 1;\n")
	fsys := fstest.MapFS{
		"20260102000000_second.sql": {Data: up},
		"20260101000000_first.sql":  {Data: up},
		"README.md":                 {Data: []byte("ignored")},
	}
	migs, err := migrate.Load(fsys, migrate.SQLite)
	if err != nil {
		t.Fatal(err)
	}
	if len(migs) != 2 || migs[0].Name != "first" || migs[1].Name != "second" {
		t.Fatalf("got %+v", migs)
	}

	fsys["oops.sql"] = &fstest.MapFile{Data: up}
	if _, err := migrate.Load(fsys, migrate.SQLite); err == nil {
		t.Error("a .sql file without a version prefix is a typo, not something to skip")
	}
	delete(fsys, "oops.sql")
	fsys["20260101000000_dup.sql"] = &fstest.MapFile{Data: up}
	if _, err := migrate.Load(fsys, migrate.SQLite); err == nil {
		t.Error("duplicate versions must be rejected")
	}
}

func TestTimestampVersionUsesUTC(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*3600)
	got := migrate.TimestampVersion(time.Date(2026, 12, 8, 9, 30, 0, 0, loc))
	if got != 20261208013000 {
		t.Fatalf("got %d", got)
	}
}

func TestSQLServerSplitsOnGOOnly(t *testing.T) {
	src := `-- +migrate Up
CREATE TABLE a (id INT);
CREATE TABLE b (id INT);
GO
CREATE PROCEDURE p AS
BEGIN
  SELECT 1;
END;
go
-- +migrate Down
DROP PROCEDURE p;
DROP TABLE b;
DROP TABLE a;
`
	m, err := migrate.Parse(src, migrate.SQLServer)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Up.Statements) != 2 || !strings.Contains(m.Up.Statements[1], "SELECT 1;\nEND;") {
		t.Fatalf("T-SQL batches must split on GO lines only: %q", m.Up.Statements)
	}
	if len(m.Down.Statements) != 1 {
		t.Fatalf("down: %q", m.Down.Statements)
	}
}
