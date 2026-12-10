//go:build perf

package migrate_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
)

// Run by docs/scripts/perf.sh in a container with a fixed CPU set and
// memory limit: PERF_DIR holds the migrations, PERF_DB_URL the database.

func peakRSS() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			n, _ := strconv.ParseInt(strings.Fields(rest)[0], 10, 64)
			return n >> 10
		}
	}
	return -1
}

func perfReport(v map[string]any) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	v["peak_rss_mb"], v["total_alloc_mb"] = peakRSS(), ms.TotalAlloc>>20
	b, _ := json.Marshal(v)
	fmt.Println("PERF " + string(b))
}

func TestPerfLint(t *testing.T) {
	dir := os.Getenv("PERF_DIR")
	if dir == "" {
		t.Skip("PERF_DIR is not set")
	}
	d, err := dburl.Dialect(os.Getenv("PERF_DB_URL"))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = migrate.LintFS(os.DirFS(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	perfReport(map[string]any{"test": "lint", "dir": os.Getenv("PERF_NAME"), "dialect": d.Name(), "seconds": time.Since(start).Seconds()})
}

func TestPerfUp(t *testing.T) {
	dir := os.Getenv("PERF_DIR")
	if dir == "" {
		t.Skip("PERF_DIR is not set")
	}
	db, d, err := dburl.Open(os.Getenv("PERF_DB_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m, err := migrate.New(db, d, os.DirFS(dir), migrate.Config{})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	res, err := m.Up(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	perfReport(map[string]any{"test": "up", "dir": os.Getenv("PERF_NAME"), "dialect": d.Name(), "applied": len(res), "seconds": time.Since(start).Seconds()})
}
