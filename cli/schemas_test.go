package cli

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

// twoSchemas makes two schemas, or MySQL databases, each with an orders
// table of its own rows, and returns their names.
func twoSchemas(t *testing.T, name string) (testdb.Target, []string) {
	t.Helper()
	var first testdb.Target
	var names []string
	for i := range 2 {
		tg := testdb.Open(t, name)
		testdb.MustExec(t, tg.DB, `CREATE TABLE orders (id int NOT NULL PRIMARY KEY, note varchar(20))`)
		testdb.MustExec(t, tg.DB, fmt.Sprintf(`INSERT INTO orders VALUES (%d, 'from %d')`, i+1, i))
		u, err := url.Parse(tg.URL)
		if err != nil {
			t.Fatal(err)
		}
		n := strings.TrimPrefix(u.Path, "/")
		if name == "postgres" {
			n = u.Query().Get("search_path")
		}
		if i == 0 {
			first = tg
		}
		names = append(names, n)
	}
	return first, names
}

// dropJobs removes, when the test ends, what the job of schemas added to
// the source, such as PostgreSQL's replication slot.
func dropJobs(t *testing.T, src, dst testdb.Target, schemas []string) {
	t.Cleanup(func() {
		if code, _, stderr := runCLI(t, "sync", "drop", "--source", src.URL, "--target", dst.URL, "--schemas", strings.Join(schemas, ",")); code != 0 {
			t.Errorf("drop: %s", stderr)
		}
	})
}

func notes(t *testing.T, db testdb.Target, table string) []string {
	t.Helper()
	rows, err := db.DB.Query(`SELECT note FROM ` + table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

func TestSyncSeveralSchemas(t *testing.T) {
	clearEnv(t)
	for _, name := range []string{"postgres", "mysql"} {
		t.Run(name+"_to_sqlite", func(t *testing.T) {
			src, schemas := twoSchemas(t, name)
			dst := testdb.Open(t, "sqlite")
			dropJobs(t, src, dst, schemas)
			code, out, stderr := runCLI(t, "sync", "--source", src.URL, "--target", dst.URL, "--schemas", strings.Join(schemas, ","), "--once")
			if code != 0 {
				t.Fatalf("%d %q", code, stderr)
			}
			for i, s := range schemas {
				if got := notes(t, dst, s+"_orders"); !slices.Equal(got, []string{fmt.Sprintf("from %d", i)}) {
					t.Fatalf("%s_orders holds %v", s, got)
				}
				if !strings.Contains(out, s+".orders: copied 1 rows\n") {
					t.Fatalf("output %q", out)
				}
			}
			code, out, _ = runCLI(t, "sync", "status", "--target", dst.URL, "--schemas", strings.Join(schemas, ","))
			if code != 0 || !strings.HasPrefix(out, "job default\n") || !strings.Contains(out, "  "+schemas[1]+".orders  ") {
				t.Fatalf("status: %d %q", code, out)
			}
		})
	}
	t.Run("postgres_to_mysql", func(t *testing.T) {
		src, schemas := twoSchemas(t, "postgres")
		dst := testdb.Open(t, "mysql")
		for _, s := range schemas {
			t.Cleanup(func() { _, _ = dst.DB.Exec("DROP DATABASE IF EXISTS `" + s + "`") })
		}
		if code, _, stderr := runCLI(t, "sync", "--source", src.URL, "--target", dst.URL, "--schemas", strings.Join(schemas, ","), "--copy-only"); code != 0 {
			t.Fatalf("%d %q", code, stderr)
		}
		for i, s := range schemas {
			if got := notes(t, dst, "`"+s+"`.orders"); !slices.Equal(got, []string{fmt.Sprintf("from %d", i)}) {
				t.Fatalf("%s.orders holds %v", s, got)
			}
		}
	})
	t.Run("sqlserver_to_sqlserver", func(t *testing.T) {
		src, dst := testdb.Open(t, "sqlserver"), testdb.Open(t, "sqlserver")
		schemas := []string{"sales", "hr"}
		for i, s := range schemas {
			testdb.MustExec(t, src.DB, `CREATE SCHEMA `+s)
			testdb.MustExec(t, src.DB, `CREATE TABLE `+s+`.orders (id int NOT NULL PRIMARY KEY, note varchar(20))`)
			testdb.MustExec(t, src.DB, fmt.Sprintf(`INSERT INTO %s.orders VALUES (%d, 'from %d')`, s, i+1, i))
		}
		if code, _, stderr := runCLI(t, "sync", "--source", src.URL, "--target", dst.URL, "--schemas", strings.Join(schemas, ","), "--copy-only"); code != 0 {
			t.Fatalf("%d %q", code, stderr)
		}
		for i, s := range schemas {
			if got := notes(t, dst, s+".orders"); !slices.Equal(got, []string{fmt.Sprintf("from %d", i)}) {
				t.Fatalf("%s.orders holds %v", s, got)
			}
		}
	})
	t.Run("sqlite", func(t *testing.T) {
		src := testdb.Open(t, "sqlite")
		code, _, stderr := runCLI(t, "sync", "--source", src.URL, "--target", "sqlite://"+t.TempDir()+"/b.db", "--schemas", "a")
		if code != 1 || !strings.Contains(stderr, "SQLite has none") {
			t.Fatalf("%d %q", code, stderr)
		}
	})
}

// Following several schemas is one job that follows them all until
// cancelled.
func TestFollowSeveralSchemasAtOnce(t *testing.T) {
	clearEnv(t)
	src, schemas := twoSchemas(t, "postgres")
	dst := testdb.Open(t, "sqlite")
	dropJobs(t, src, dst, schemas)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := globals{source: src.URL, target: dst.URL, schemas: strings.Join(schemas, ","), job: "default", batch: 100, names: "keep"}
	done := make(chan error, 1)
	var out bytes.Buffer
	go func() { done <- runSync(ctx, g, nil, &out) }()
	db, _, err := dburl.Open(dst.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testdb.MustExec(t, src.DB, `INSERT INTO orders VALUES (9, 'later')`)
	deadline := time.Now().Add(60 * time.Second)
	for {
		var n int
		err := db.QueryRow(`SELECT COUNT(*) FROM "` + schemas[0] + `_orders" WHERE id = 9`).Scan(&n)
		if err == nil && n == 1 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the change did not arrive")
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), schemas[1]+".orders: copied 1 rows\n") || !strings.Contains(out.String(), "\nstopped") {
		t.Fatalf("output %q", out.String())
	}
}
