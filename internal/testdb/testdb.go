// Package testdb gives tests an isolated database per supported engine.
package testdb

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
)

// Target is one isolated, empty database for a test.
type Target struct {
	Name    string
	DB      *sql.DB
	Dialect migrate.Dialect
	URL     string

	client, clientEnv, prefix string
}

// RunScript feeds script to the engine's own command-line client (psql,
// mysql, sqlcmd, sqlite3, cockroach sql), connected to this target, and
// returns what the client printed.
func (tg Target) RunScript(t *testing.T, script string) (string, error) {
	t.Helper()
	if tg.client == "" {
		if os.Getenv("MIGRATE_TEST_REQUIRE_ALL") != "" {
			t.Fatal(tg.Name + ": no command-line client: " + tg.clientEnv + " is not set")
		}
		t.Skip(tg.Name + ": no command-line client: " + tg.clientEnv + " is not set")
	}
	cmd := exec.Command("sh", "-c", tg.client)
	cmd.Stdin = strings.NewReader(tg.prefix + script)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

type server struct {
	name, env, clientEnv string
	isolate              func(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL
	use                  func(id string) string
}

func searchPath(id string) string { return "SET search_path TO " + id + ";\n" }
func useDB(id string) string      { return "USE " + id + ";\n" }

var servers = []server{
	{"postgres", "MIGRATE_TEST_POSTGRES_URL", "MIGRATE_TEST_POSTGRES_CLI", isolatePostgres, searchPath},
	{"cockroachdb", "MIGRATE_TEST_COCKROACH_URL", "MIGRATE_TEST_COCKROACH_CLI", isolatePostgres, searchPath},
	{"mysql", "MIGRATE_TEST_MYSQL_URL", "MIGRATE_TEST_MYSQL_CLI", isolateMySQL, useDB},
	{"mariadb", "MIGRATE_TEST_MARIADB_URL", "MIGRATE_TEST_MARIADB_CLI", isolateMySQL, useDB},
	{"tidb", "MIGRATE_TEST_TIDB_URL", "MIGRATE_TEST_TIDB_CLI", isolateMySQL, useDB},
	{"sqlserver", "MIGRATE_TEST_SQLSERVER_URL", "MIGRATE_TEST_SQLSERVER_CLI", func(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL {
		MustExec(t, admin, `CREATE DATABASE `+id)
		t.Cleanup(func() {
			_, _ = admin.Exec(`ALTER DATABASE ` + id + ` SET SINGLE_USER WITH ROLLBACK IMMEDIATE`)
			_, _ = admin.Exec(`DROP DATABASE ` + id)
		})
		q := base.Query()
		q.Set("database", id)
		base.RawQuery = q.Encode()
		return base
	}, func(id string) string { return "USE " + id + "\nGO\n" }},
}

func isolatePostgres(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL {
	MustExec(t, admin, `CREATE SCHEMA `+id)
	t.Cleanup(func() { _, _ = admin.Exec(`DROP SCHEMA IF EXISTS ` + id + ` CASCADE`) })
	q := base.Query()
	q.Set("search_path", id)
	base.RawQuery = q.Encode()
	return base
}

func isolateMySQL(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL {
	MustExec(t, admin, `CREATE DATABASE `+id)
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + id) })
	base.Path = "/" + id
	return base
}

// MustExec runs q or fails the test.
func MustExec(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// Each runs fn against SQLite and every server database whose
// MIGRATE_TEST_*_URL is set; MIGRATE_TEST_REQUIRE_ALL turns a missing URL
// into a failure.
func Each(t *testing.T, fn func(t *testing.T, tg Target)) {
	t.Helper()
	names := []string{"sqlite"}
	for _, srv := range servers {
		names = append(names, srv.name)
	}
	for _, n := range names {
		t.Run(n, func(t *testing.T) { fn(t, Open(t, n)) })
	}
}

// EachPair runs fn for every ordered pair of the named engines, each side
// its own isolated database, in subtests named "<src>_to_<dst>".
func EachPair(t *testing.T, names []string, fn func(t *testing.T, src, dst Target)) {
	t.Helper()
	for _, s := range names {
		for _, d := range names {
			t.Run(s+"_to_"+d, func(t *testing.T) { fn(t, Open(t, s), Open(t, d)) })
		}
	}
}

// Open returns a new isolated database of the named engine ("sqlite",
// "postgres", "mysql", …), skipping the test when the engine's
// MIGRATE_TEST_*_URL is not set.
func Open(t *testing.T, name string) Target {
	t.Helper()
	if name == "sqlite" {
		path := filepath.Join(t.TempDir(), randHex()+".db")
		raw := "sqlite://" + path
		db, d, err := dburl.Open(raw)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		tg := Target{Name: "sqlite", DB: db, Dialect: d, URL: raw, clientEnv: "sqlite3 on PATH"}
		if _, err := exec.LookPath("sqlite3"); err == nil {
			tg.client = "sqlite3 -bail '" + path + "'"
		}
		return tg
	}
	i := slices.IndexFunc(servers, func(s server) bool { return s.name == name })
	if i < 0 {
		t.Fatalf("testdb: unknown engine %q", name)
	}
	srv := servers[i]
	raw := os.Getenv(srv.env)
	if raw == "" {
		if os.Getenv("MIGRATE_TEST_REQUIRE_ALL") != "" {
			t.Fatal(srv.env + " is not set")
		}
		t.Skip(srv.env + " is not set")
	}
	admin, _, err := dburl.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	base, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	id := "t_" + randHex()
	u := srv.isolate(t, admin, base, id)
	db, d, err := dburl.Open(u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return Target{Name: srv.name, DB: db, Dialect: d, URL: u.String(),
		client: os.Getenv(srv.clientEnv), clientEnv: srv.clientEnv, prefix: srv.use(id)}
}

func randHex() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
