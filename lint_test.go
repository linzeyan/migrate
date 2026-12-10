package migrate

import (
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
)

func lintOne(t *testing.T, d Dialect, up string) []Problem {
	t.Helper()
	mig, err := Parse("-- +migrate Up\n"+up+"\n-- +migrate Down\n", d)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	mig.Source = "1_x.sql"
	return Lint(mig, d)
}

func onlyErrors(ps []Problem) []Problem {
	var out []Problem
	for _, p := range ps {
		if p.Severity == SeverityError {
			out = append(out, p)
		}
	}
	return out
}

// TestLintFindsStatementsThatWouldFailOrBreakTheTransaction lists, per
// engine, statements the database would reject or that would commit the
// migration's transaction half way, and the message that must name them.
func TestLintFindsStatementsThatWouldFailOrBreakTheTransaction(t *testing.T) {
	cases := []struct {
		d    Dialect
		sql  string
		want string
	}{
		{Postgres, "CREATE TABLE t (id INT;", "1 ( without a matching )"},
		{Postgres, "SELECT 1);", "a ) on its line 1 has no matching ("},
		{Postgres, "CREATE INDEX CONCURRENTLY i ON t (a);", "CREATE INDEX CONCURRENTLY cannot run inside a transaction"},
		{Postgres, "create unique index concurrently i on t (a);", "CREATE UNIQUE INDEX CONCURRENTLY cannot run"},
		{Postgres, "DROP INDEX CONCURRENTLY i;", "DROP INDEX CONCURRENTLY cannot run"},
		{Postgres, "REINDEX (VERBOSE) TABLE CONCURRENTLY t;", "REINDEX (VERBOSE) TABLE CONCURRENTLY cannot run"},
		{Postgres, "VACUUM ANALYZE t;", "VACUUM cannot run"},
		{Postgres, "CREATE DATABASE x;", "CREATE DATABASE cannot run"},
		{Postgres, "DROP TABLESPACE x;", "DROP TABLESPACE cannot run"},
		{Postgres, "ALTER SYSTEM SET work_mem = '64MB';", "ALTER SYSTEM cannot run"},
		{Postgres, "COMMIT;", "COMMIT ends the transaction"},
		{Postgres, "BEGIN;", "BEGIN ends the transaction"},
		{Postgres, "END;", "END ends the transaction"},
		{Postgres, "ROLLBACK;", "ROLLBACK ends the transaction"},
		{Postgres, "ABORT;", "ABORT ends the transaction"},
		{Postgres, "START TRANSACTION ISOLATION LEVEL SERIALIZABLE;", "START ends the transaction"},
		{Postgres, `\c otherdb`, `\c is a psql command`},
		{MySQL, "DELIMITER //", "DELIMITER is a command of the mysql client"},
		{MySQL, "START TRANSACTION;", "START ends the transaction"},
		{MySQL, "COMMIT WORK;", "COMMIT ends the transaction"},
		{MySQL, "CREATE TABLE t (id INT, name VARCHAR(10);", "1 ( without a matching )"},
		{SQLite, "VACUUM;", "VACUUM cannot run"},
		{SQLite, "BEGIN IMMEDIATE;", "BEGIN ends the transaction"},
		{SQLite, "END TRANSACTION;", "END ends the transaction"},
		{SQLServer, "CREATE DATABASE x", "CREATE DATABASE cannot run"},
		{SQLServer, "ALTER DATABASE CURRENT SET RECOVERY SIMPLE", "ALTER DATABASE cannot run"},
		{SQLServer, "BACKUP DATABASE x TO DISK = 'x.bak'", "BACKUP DATABASE cannot run"},
		{SQLServer, "CREATE FULLTEXT CATALOG c", "CREATE FULLTEXT CATALOG cannot run"},
		{SQLServer, "SELECT 1\nCREATE FULLTEXT INDEX ON t (a) KEY INDEX pk", "CREATE FULLTEXT INDEX cannot run"},
		{SQLServer, ":setvar x 1", ":setvar is a sqlcmd command"},
		{SQLServer, "CREATE TABLE t (id INT", "1 ( without a matching )"},
	}
	for _, c := range cases {
		t.Run(c.d.Name()+"/"+c.sql, func(t *testing.T) {
			ps := onlyErrors(lintOne(t, c.d, c.sql))
			if len(ps) != 1 || !strings.Contains(ps[0].Message, c.want) {
				t.Fatalf("want one error containing %q, got %v", c.want, ps)
			}
			if ps[0].Direction != DirUp || ps[0].Statement != 1 || ps[0].Source != "1_x.sql" {
				t.Fatalf("the error must point at up statement 1 of 1_x.sql: %+v", ps[0])
			}
		})
	}
}

// TestLintLeavesValidSQLAlone is the other half: text that looks like a
// problem but is not, which a check based on words would trip over.
func TestLintLeavesValidSQLAlone(t *testing.T) {
	cases := []struct {
		d   Dialect
		sql string
	}{
		{Postgres, "INSERT INTO log (msg) VALUES ('COMMIT; VACUUM; (((');"},
		{Postgres, "-- COMMIT\nSELECT 1; /* ) CREATE INDEX CONCURRENTLY */"},
		{Postgres, `CREATE FUNCTION f() RETURNS void AS $body$ BEGIN COMMIT; END $body$ LANGUAGE plpgsql;`},
		{Postgres, `DO $$ BEGIN PERFORM 1; END $$;`},
		{Postgres, `CREATE TABLE "commit" ("(" INT);`},
		{Postgres, "ROLLBACK TO SAVEPOINT s;"},
		{Postgres, "SAVEPOINT s;"},
		{Postgres, "CREATE INDEX i ON t (a);"},
		{Postgres, "SELECT 'it''s (';"},
		{MySQL, "INSERT INTO t VALUES ('it\\'s (');"},
		{MySQL, "CREATE TABLE `begin` (`(` INT);"},
		{MySQL, "SELECT 1; # COMMIT ("},
		{MySQL, "-- +migrate StatementBegin\nCREATE PROCEDURE p()\nBEGIN\n  START TRANSACTION;\n  COMMIT;\nEND\n-- +migrate StatementEnd"},
		{MySQL, "ROLLBACK WORK TO SAVEPOINT s;"},
		{SQLite, "CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = 1; END;"},
		{SQLServer, "CREATE TABLE [x(] (id INT)"},
		{SQLServer, "BEGIN TRANSACTION\nUPDATE t SET a = 1\nCOMMIT"},
		{SQLServer, "CREATE PROCEDURE p AS BACKUP DATABASE x TO DISK = 'x.bak'"},
		{SQLServer, "CREATE OR ALTER PROCEDURE p AS BEGIN CREATE DATABASE x END"},
		{SQLServer, "SELECT ':setvar'"},
	}
	for _, c := range cases {
		t.Run(c.d.Name()+"/"+c.sql, func(t *testing.T) {
			if ps := lintOne(t, c.d, c.sql); len(ps) != 0 {
				t.Fatalf("valid SQL reported: %v", ps)
			}
		})
	}
}

func TestLintAllowsWhatOnlyFailsInATransactionInNoTransactionSections(t *testing.T) {
	for _, c := range []struct {
		d   Dialect
		sql string
	}{
		{Postgres, "CREATE INDEX CONCURRENTLY i ON t (a);"},
		{Postgres, "COMMIT;"},
		{SQLite, "VACUUM;"},
		{SQLServer, "CREATE DATABASE x"},
	} {
		if ps := lintOne(t, c.d, "-- +migrate NoTransaction\n"+c.sql); len(ps) != 0 {
			t.Errorf("%s %q in a NoTransaction section: %v", c.d.Name(), c.sql, ps)
		}
	}
	ps := lintOne(t, Postgres, "-- +migrate NoTransaction\nSELECT (1;")
	if len(ps) != 1 {
		t.Fatalf("syntax problems are found in NoTransaction sections too: %v", ps)
	}
}

func TestLintChecksStatementBlocksAndTheDownSection(t *testing.T) {
	mig, err := Parse("-- +migrate Up\n-- +migrate StatementBegin\nSELECT 'open\n-- +migrate StatementEnd\n-- +migrate Down\nDROP TABLE t (;\n", Postgres)
	if err != nil {
		t.Fatal(err)
	}
	ps := Lint(mig, Postgres)
	if len(ps) != 2 || !strings.Contains(ps[0].Message, "' quote is not closed") || ps[1].Direction != DirDown {
		t.Fatalf("want an unclosed quote in up and a parenthesis in down: %v", ps)
	}
	for _, src := range []string{"SELECT /* open", "SELECT $x$ open"} {
		mig, err := Parse("-- +migrate Up\n-- +migrate StatementBegin\n"+src+"\n-- +migrate StatementEnd\n", Postgres)
		if err != nil {
			t.Fatal(err)
		}
		if ps := Lint(mig, Postgres); len(ps) != 1 || !strings.Contains(ps[0].Message, "is not closed") {
			t.Fatalf("%q: %v", src, ps)
		}
	}
}

func TestLintWarnsWithoutStopping(t *testing.T) {
	ps := lintOne(t, SQLite, "PRAGMA foreign_keys = OFF;")
	if len(ps) != 1 || ps[0].Severity != SeverityWarning || !strings.Contains(ps[0].Message, "foreign_keys does nothing") {
		t.Fatalf("%v", ps)
	}
	ps = lintOne(t, Postgres, "")
	if len(ps) != 1 || ps[0].Severity != SeverityWarning || ps[0].Statement != 0 {
		t.Fatalf("an empty Up section: %v", ps)
	}
	if got := ps[0].String(); got != "1_x.sql: up: warning: the Up section has no statements" {
		t.Fatalf("String: %q", got)
	}
}

func TestLintFSReportsEveryFileNotJustTheFirst(t *testing.T) {
	fsys := fstest.MapFS{
		"1_a.sql":       {Data: []byte("-- +migrate Up\nCREATE TABLE a (id INT);\n-- +migrate Down\nDROP TABLE a;\n")},
		"2_b.sql":       {Data: []byte("-- +migrate Up\nCREATE TABLE b (id INT;\n")},
		"3_c.sql":       {Data: []byte("-- +migrate Up\nSELECT 1;\n-- +migrate Bogus\n")},
		"3_dup.sql":     {Data: []byte("-- +migrate Up\nSELECT 1;\n-- +migrate Down\n")},
		"x.sql":         {Data: []byte("")},
		"4_d.up.sql":    {Data: []byte("")},
		"notes.txt":     {Data: []byte("ignored")},
		"sub/9_s.sql":   {Data: []byte("ignored, only the root is read")},
		"5_go_like.sql": {Data: []byte("SELECT 1;")},
	}
	ps, err := LintFS(fsys, Postgres)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range ps {
		got = append(got, p.String())
	}
	want := []string{
		"2_b.sql: warning: no \"-- +migrate Down\" section, so it cannot be rolled back",
		"2_b.sql: up statement 1: error: 1 ( without a matching )",
		"3_c.sql:3: error: unknown directive \"Bogus\"",
		"3_dup.sql: error: version 3 is also used by 3_c.sql",
		"4_d.up.sql: error: looks like golang-migrate's .up.sql/.down.sql layout; merge each pair into one <version>_<name>.sql with \"-- +migrate Up\" and \"-- +migrate Down\" sections",
		"5_go_like.sql:1: error: SQL before \"-- +migrate Up\"",
		"x.sql: error: file name must be <version>_<name>.sql",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := LintFS(brokenFS{}, Postgres); err == nil {
		t.Fatal("an unreadable directory must be an error")
	}
}

type brokenFS struct{}

func (brokenFS) Open(string) (fs.File, error) { return nil, fs.ErrPermission }

func TestLintReadsPostgresEscapeStrings(t *testing.T) {
	if ps := lintOne(t, Postgres, `ALTER TABLE t ALTER COLUMN a SET DEFAULT e'it\'s';`); len(ps) != 0 {
		t.Fatalf("a backslash-escaped quote inside E'' does not close the string: %v", ps)
	}
	if ps := lintOne(t, Postgres, `SELECT 'x\';`); len(ps) != 0 {
		t.Fatalf("a backslash in a standard string is a plain character: %v", ps)
	}
}
