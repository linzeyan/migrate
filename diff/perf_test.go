//go:build perf

package diff_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/diff"
)

// TestPerfDiff is run by scripts/perf.sh inside a container with a fixed
// CPU set and memory limit. It diffs a schema of PERF_DIFF_TABLES tables
// (default 300), each with 20 columns, two indexes, a check, a foreign key
// and a view, against a version where every table changed, on the dev
// database PERF_DEV_URL (sqlite:// needs no server).
func TestPerfDiff(t *testing.T) {
	devURL := os.Getenv("PERF_DEV_URL")
	if devURL == "" {
		t.Skip("PERF_DEV_URL is not set")
	}
	n := 300
	if v := os.Getenv("PERF_DIFF_TABLES"); v != "" {
		n, _ = strconv.Atoi(v)
	}
	db, d, err := dburl.Open(devURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sep := ";\n"
	if d == migrate.SQLServer {
		sep = "\nGO\n"
	}
	schema := func(changed bool) string {
		var b strings.Builder
		for i := range n {
			if changed && i%10 == 9 {
				continue
			}
			fmt.Fprintf(&b, "CREATE TABLE t%d (id INT NOT NULL PRIMARY KEY", i)
			for c := range 18 {
				typ := "INT"
				if c%3 == 1 {
					typ = "VARCHAR(100)"
					if changed && c == 1 {
						typ = "VARCHAR(200)"
					}
				}
				fmt.Fprintf(&b, ", c%d %s", c, typ)
			}
			if changed {
				b.WriteString(", added INT")
			}
			if i > 0 && !(changed && (i-1)%10 == 9) {
				fmt.Fprintf(&b, ", parent INT, CONSTRAINT t%d_fk FOREIGN KEY (parent) REFERENCES t%d (id)", i, i-1)
			} else {
				b.WriteString(", parent INT")
			}
			limit := 0
			if changed {
				limit = 1
			}
			fmt.Fprintf(&b, ", CONSTRAINT t%d_ck CHECK (c0 > %d))%s", i, limit, sep)
			fmt.Fprintf(&b, "CREATE INDEX t%d_a ON t%d (c0)%s", i, i, sep)
			cols := "c1"
			if changed {
				cols = "c1, c2"
			}
			fmt.Fprintf(&b, "CREATE INDEX t%d_b ON t%d (%s)%s", i, i, cols, sep)
			fmt.Fprintf(&b, "CREATE VIEW v%d AS SELECT id, c0, c1 FROM t%d%s", i, i, sep)
		}
		return b.String()
	}
	fsys := fstest.MapFS{"1_init.sql": {Data: []byte("-- +migrate Up\n" + schema(false))}}
	m, err := migrate.New(db, d, fsys, migrate.Config{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	peak := make(chan uint64)
	go func() {
		var p uint64
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			p = max(p, ms.HeapInuse)
			select {
			case <-done:
				peak <- p
				return
			case <-tick.C:
			}
		}
	}()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	plan, err := diff.Generate(context.Background(), diff.Options{Dialect: d, Dev: db, Migrations: m.Migrations()}, diff.FromSQL(schema(true)))
	secs := time.Since(start).Seconds()
	close(done)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Up) < n {
		t.Fatalf("every table changed, want at least %d statements, got %d", n, len(plan.Up))
	}
	b, _ := json.Marshal(map[string]any{"test": "diff", "dialect": d.Name(), "tables": n, "up": len(plan.Up), "down": len(plan.Down),
		"seconds": secs, "alloc_mb": (after.TotalAlloc - before.TotalAlloc) >> 20, "peak_heap_inuse_mb": <-peak >> 20})
	fmt.Println("PERF " + string(b))
}
