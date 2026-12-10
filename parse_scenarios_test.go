package migrate_test

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
)

func up(t *testing.T, d migrate.Dialect, body string) []string {
	t.Helper()
	m, err := migrate.Parse("-- +migrate Up\n"+body, d)
	if err != nil {
		t.Fatal(err)
	}
	return m.Up.Statements
}

func TestParseAcceptsUTF8BOM(t *testing.T) {
	if _, err := migrate.Parse("\ufeff-- +migrate Up\nSELECT 1;\n", migrate.SQLite); err != nil {
		t.Fatalf("editors on Windows save a BOM; the file must still parse: %v", err)
	}
}

func TestParseSplitsAfterTrailingComment(t *testing.T) {
	got := up(t, migrate.SQLite, "CREATE TABLE a (id INT); -- first\nCREATE TABLE b (id INT);\n")
	if len(got) != 2 {
		t.Fatalf("a comment after the semicolon must not glue two statements together: %q", got)
	}
}

func TestParseKeepsSemicolonsInsideStrings(t *testing.T) {
	got := up(t, migrate.SQLite, "INSERT INTO notes (body) VALUES ('first line;\nsecond line');\nSELECT 1;\n")
	if len(got) != 2 || !strings.Contains(got[0], "second line')") {
		t.Fatalf("a string spanning lines must stay one statement: %q", got)
	}
	got = up(t, migrate.SQLite, "INSERT INTO notes (body) VALUES ('it''s;\nfine');\n")
	if len(got) != 1 {
		t.Fatalf("an escaped quote must not end the string: %q", got)
	}
}

func TestParseKeepsSemicolonsInsideBlockComments(t *testing.T) {
	got := up(t, migrate.SQLite, "/* setup;\n   more; */\nCREATE TABLE a (id INT);\n")
	if len(got) != 1 {
		t.Fatalf("semicolons inside /* */ must not split: %q", got)
	}
}

func TestParsePostgresDollarQuotedBodyWithoutStatementBegin(t *testing.T) {
	got := up(t, migrate.Postgres, `CREATE FUNCTION touch() RETURNS trigger AS $fn$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$fn$ LANGUAGE plpgsql;
CREATE TABLE a (id INT);
`)
	if len(got) != 2 || !strings.Contains(got[0], "RETURN NEW;") {
		t.Fatalf("a dollar-quoted body must stay one statement: %q", got)
	}
}

func TestParsePostgresEscapeStringWithQuote(t *testing.T) {
	got := up(t, migrate.Postgres, `INSERT INTO a (s) VALUES (E'it\'s; fine'), (e'\\');
CREATE TABLE b (name TEXT DEFAULT 'x\');
`)
	if len(got) != 2 || !strings.Contains(got[0], `it\'s; fine`) {
		t.Fatalf("an E'' string ends at its unescaped quote, a plain one at the first quote: %q", got)
	}
}

func TestParseMySQLBacktickIdentifierWithSemicolon(t *testing.T) {
	got := up(t, migrate.MySQL, "CREATE TABLE `odd;\nname` (id INT);\n")
	if len(got) != 1 {
		t.Fatalf("a backtick identifier must not split: %q", got)
	}
}

func TestLoadExplainsGolangMigrateFiles(t *testing.T) {
	_, err := migrate.Load(fstest.MapFS{
		"1_init.up.sql":   {Data: []byte("CREATE TABLE a (id INT);")},
		"1_init.down.sql": {Data: []byte("DROP TABLE a;")},
	}, migrate.SQLite)
	if err == nil || !strings.Contains(err.Error(), "golang-migrate") {
		t.Fatalf("files in golang-migrate's .up.sql/.down.sql layout need a pointed error, got %v", err)
	}
}

func TestLoadRejectsVersionOverflow(t *testing.T) {
	_, err := migrate.Load(fstest.MapFS{
		"99999999999999999999_big.sql": {Data: []byte("-- +migrate Up\n")},
	}, migrate.SQLite)
	if err == nil {
		t.Fatal("a version beyond int64 must be an error, not wrap around")
	}
}

func TestGoMigrationValidation(t *testing.T) {
	ok := func(context.Context, migrate.Execer) error { return nil }
	cases := map[string][]migrate.GoMigration{
		"nil Up":          {{Version: 5, Name: "a"}},
		"zero version":    {{Version: 0, Name: "a", Up: ok}},
		"empty name":      {{Version: 5, Up: ok}},
		"duplicate in Go": {{Version: 5, Name: "a", Up: ok}, {Version: 5, Name: "b", Up: ok}},
		"slash in name":   {{Version: 5, Name: "a/b", Up: ok}},
	}
	for name, gm := range cases {
		if _, err := migrate.New(nil, migrate.SQLite, nil, migrate.Config{Go: gm}); err == nil {
			t.Errorf("%s: must be rejected when the Migrator is built", name)
		}
	}
}

func TestParseRejectsUnterminatedString(t *testing.T) {
	_, err := migrate.Parse("-- +migrate Up\nINSERT INTO a VALUES ('oops);\n-- +migrate Down\nDELETE FROM a;\n", migrate.SQLite)
	if err == nil || !strings.Contains(err.Error(), "not closed") {
		t.Fatalf("a missing quote would swallow the Down section; it must be an error, got %v", err)
	}
}

func TestParseDropsCommentOnlyChunks(t *testing.T) {
	got := up(t, migrate.MySQL, "CREATE TABLE a (id INT);\n/* trailing note */\n-- and a line comment\n")
	if len(got) != 1 {
		t.Fatalf("MySQL rejects an empty query; comment-only chunks must not be sent: %q", got)
	}
}

func TestParseMySQLBackslashEscape(t *testing.T) {
	got := up(t, migrate.MySQL, "INSERT INTO a VALUES ('it\\'s;\nok');\nSELECT 1;\n")
	if len(got) != 2 {
		t.Fatalf("MySQL treats \\' as an escaped quote: %q", got)
	}
}

func TestParseSQLServerIgnoresGOInsideStrings(t *testing.T) {
	got := up(t, migrate.SQLServer, "INSERT INTO a VALUES ('line\nGO\nstill string')\nGO\nSELECT 1\n")
	if len(got) != 2 {
		t.Fatalf("a GO line inside a string is data, not a batch separator: %q", got)
	}
}
