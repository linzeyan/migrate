package diff

import (
	"context"
	"database/sql"
	"testing"
)

func inspectSQLiteText(t *testing.T, ddl string) *table {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	s, err := inspectSQLite(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	return s.tables["t"]
}

func TestSQLiteClausesPragmasCannotSeeStillRebuild(t *testing.T) {
	base := `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b) ON CONFLICT ABORT)`
	same := inspectSQLiteText(t, `create table t (id integer primary key, a text collate nocase, b text unique on conflict replace, unique (a, b) on conflict abort)`)
	if sqliteTableChanged(inspectSQLiteText(t, base), same) {
		t.Fatal("the same table written in another case must not be rebuilt")
	}
	for name, ddl := range map[string]string{
		"column collation":        `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE RTRIM, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b) ON CONFLICT ABORT)`,
		"column conflict clause":  `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT UNIQUE ON CONFLICT IGNORE, UNIQUE (a, b) ON CONFLICT ABORT)`,
		"table conflict clause":   `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b) ON CONFLICT FAIL)`,
		"primary key on conflict": `CREATE TABLE t (id INTEGER PRIMARY KEY ON CONFLICT REPLACE, a TEXT COLLATE NOCASE, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b) ON CONFLICT ABORT)`,
		"collation dropped":       `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b) ON CONFLICT ABORT)`,
		"table conflict dropped":  `CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, b TEXT UNIQUE ON CONFLICT REPLACE, UNIQUE (a, b))`,
	} {
		if !sqliteTableChanged(inspectSQLiteText(t, base), inspectSQLiteText(t, ddl)) {
			t.Errorf("%s: SQLite's pragmas do not report it, so it must be read from the CREATE TABLE text", name)
		}
	}
}
