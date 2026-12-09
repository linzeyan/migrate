// Package testdb gives tests an isolated database per supported engine.
package testdb

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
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
}

type server struct {
	name, env string
	isolate   func(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL
}

var servers = []server{
	{"postgres", "MIGRATE_TEST_POSTGRES_URL", isolatePostgres},
	{"cockroachdb", "MIGRATE_TEST_COCKROACH_URL", isolatePostgres},
	{"mysql", "MIGRATE_TEST_MYSQL_URL", isolateMySQL},
	{"mariadb", "MIGRATE_TEST_MARIADB_URL", isolateMySQL},
	{"tidb", "MIGRATE_TEST_TIDB_URL", isolateMySQL},
	{"singlestore", "MIGRATE_TEST_SINGLESTORE_URL", isolateMySQL},
	{"sqlserver", "MIGRATE_TEST_SQLSERVER_URL", func(t *testing.T, admin *sql.DB, base *url.URL, id string) *url.URL {
		MustExec(t, admin, `CREATE DATABASE `+id)
		t.Cleanup(func() {
			_, _ = admin.Exec(`ALTER DATABASE ` + id + ` SET SINGLE_USER WITH ROLLBACK IMMEDIATE`)
			_, _ = admin.Exec(`DROP DATABASE ` + id)
		})
		q := base.Query()
		q.Set("database", id)
		base.RawQuery = q.Encode()
		return base
	}},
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
	t.Run("sqlite", func(t *testing.T) {
		raw := "sqlite://" + filepath.Join(t.TempDir(), "test.db")
		db, d, err := dburl.Open(raw)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		fn(t, Target{"sqlite", db, d, raw})
	})
	for _, srv := range servers {
		t.Run(srv.name, func(t *testing.T) {
			raw := os.Getenv(srv.env)
			if raw == "" {
				if why := skipped(srv.name); why != "" {
					t.Skip(srv.name + ": " + why)
				}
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
			u := srv.isolate(t, admin, base, "t_"+randHex())
			db, d, err := dburl.Open(u.String())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			fn(t, Target{srv.name, db, d, u.String()})
		})
	}
}

func randHex() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func skipped(name string) string {
	for _, entry := range strings.Split(os.Getenv("MIGRATE_TEST_SKIP"), ",") {
		if n, why, _ := strings.Cut(entry, "="); n == name {
			return why
		}
	}
	return ""
}
