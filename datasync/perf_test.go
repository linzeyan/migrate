//go:build perf

package datasync

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
)

// The perf tests are run by scripts/perf.sh inside a container with a
// fixed CPU set and memory limit; they read their endpoints from PERF_*.

func perfEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Skipf("%s is not set", name)
	}
	return v
}

func perfOpen(t *testing.T, url string) (*sql.DB, migrate.Dialect) {
	t.Helper()
	db, d, err := dburl.Open(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, d
}

// procStatus returns a field of /proc/self/status in bytes.
func procStatus(field string) int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, field+":"); ok {
			f := strings.Fields(rest)
			n, _ := strconv.ParseInt(f[0], 10, 64)
			return n * 1024
		}
	}
	return -1
}

func report(t *testing.T, v map[string]any) {
	t.Helper()
	b, _ := json.Marshal(v)
	fmt.Println("PERF " + string(b))
}

// TestPerfSeed fills PostgreSQL with PERF_ROWS wide rows.
func TestPerfSeed(t *testing.T) {
	db, _ := perfOpen(t, perfEnv(t, "PERF_SEED_URL"))
	rows := perfEnv(t, "PERF_ROWS")
	for _, q := range []string{
		`DROP TABLE IF EXISTS wide`,
		`CREATE TABLE wide (id bigint PRIMARY KEY, a integer, b bigint, c numeric(12,2), d double precision, e boolean,
			f timestamptz, g date, h varchar(200), body text, doc jsonb)`,
		`INSERT INTO wide SELECT i, i % 1000, i * 7, (i % 100000) / 100.0, i / 3.0, i % 2 = 0,
			timestamptz '2026-01-01 00:00:00+00' - i * interval '1 second', date '2020-01-01' + (i % 2000),
			'name ' || i || ' ' || md5(i::text), repeat(md5(i::text) || md5((i + 1)::text), 32),
			jsonb_build_object('id', i, 'tags', jsonb_build_array('a', 'b', md5(i::text)), 'nested', jsonb_build_object('x', i % 7, 'y', repeat('z', 400)))
			FROM generate_series(1, ` + rows + `) i`,
		`CREATE INDEX wide_a ON wide (a)`,
		`CREATE UNIQUE INDEX wide_h ON wide (h)`,
		`ANALYZE wide`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
}

func perfOptions(t *testing.T) Options {
	t.Helper()
	srcURL, dstURL := perfEnv(t, "PERF_SRC_URL"), perfEnv(t, "PERF_DST_URL")
	src, srcD := perfOpen(t, srcURL)
	opts := Options{Source: src, SourceDialect: srcD, SourceURL: srcURL, Tables: []string{"wide"}, Job: os.Getenv("PERF_JOB")}
	if IsDocumentURL(dstURL) {
		opts.TargetURL = dstURL
	} else {
		opts.Target, opts.TargetDialect = perfOpen(t, dstURL)
	}
	if b := os.Getenv("PERF_BATCH"); b != "" {
		opts.Batch, _ = strconv.Atoi(b)
	}
	opts.Prefix = os.Getenv("PERF_PREFIX")
	if os.Getenv("PERF_RULES") != "" {
		now := map[string]string{"postgres": "now()", "mysql": "NOW(6)", "sqlserver": "SYSUTCDATETIME()", "sqlite": "CURRENT_TIMESTAMP"}
		stamp := map[string]string{"postgres": "timestamptz", "mysql": "datetime(6)", "sqlserver": "datetime2", "sqlite": "TEXT"}
		opts.Where = map[string]string{"wide": "a < 900"}
		opts.Columns = map[string][]string{"wide": {"id", "a", "b", "f", "h", "body", "doc"}}
		opts.Rename = map[string]string{"wide.h": "name"}
		opts.Add = map[string]Computed{"wide.twice": {Type: "bigint", Expr: "b * 2"}}
		opts.Indexes = true
		if opts.Target != nil {
			f := opts.TargetDialect.Family()
			opts.TargetWhere = map[string]string{"wide": "a >= 0"}
			opts.TargetAdd = map[string]Computed{"wide.synced_at": {Type: stamp[f], Expr: now[f]}}
		}
	}
	return opts
}

func perfReport(t *testing.T, test string, opts Options, rows int64, d time.Duration, peakHeap uint64) {
	t.Helper()
	report(t, map[string]any{"test": test, "src": opts.SourceDialect.Name(), "dst": perfEnv(t, "PERF_DST_NAME"),
		"rules": os.Getenv("PERF_RULES") != "", "rows": rows, "seconds": d.Seconds(), "rows_per_s": float64(rows) / d.Seconds(),
		"peak_rss_mb": procStatus("VmHWM") >> 20, "peak_heap_inuse_mb": peakHeap >> 20})
}

// heapSampler records the peak heap in use until stopped.
func heapSampler() (stop func() uint64) {
	done := make(chan struct{})
	peak := make(chan uint64)
	go func() {
		var p uint64
		tick := time.NewTicker(200 * time.Millisecond)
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
	return func() uint64 { close(done); return <-peak }
}

// TestPerfVerify compares the wide table on the source with what a copy
// wrote to the target.
func TestPerfVerify(t *testing.T) {
	opts := perfOptions(t)
	stop := heapSampler()
	start := time.Now()
	res, err := Verify(context.Background(), opts)
	d := time.Since(start)
	peak := stop()
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Problem != "" || res[0].Missing+res[0].Different+res[0].Extra != 0 {
		t.Fatalf("verify after a copy must find no differences: %+v", res)
	}
	perfReport(t, "verify", opts, res[0].Rows, d, peak)
}

// TestPerfCheck runs every check a sync runs, including reading every
// source value a narrowing --type could change.
func TestPerfCheck(t *testing.T) {
	opts := perfOptions(t)
	opts.Types = map[string]string{"wide.a": "smallint", "wide.b": "integer"}
	stop := heapSampler()
	start := time.Now()
	err := Check(context.Background(), opts)
	d := time.Since(start)
	peak := stop()
	if err != nil {
		t.Fatalf("every value fits the narrower types, the check must pass: %v", err)
	}
	perfReport(t, "check", opts, 0, d, peak)
}

// TestPerfSchemas copies the wide tables of PERF_SCHEMAS (comma-separated
// PostgreSQL schemas) at the same time, as --schemas does.
func TestPerfSchemas(t *testing.T) {
	schemas := strings.Split(perfEnv(t, "PERF_SCHEMAS"), ",")
	srcURL, dstURL := perfEnv(t, "PERF_SRC_URL"), perfEnv(t, "PERF_DST_URL")
	var total atomic.Int64
	stop := heapSampler()
	start := time.Now()
	errs := make(chan error, len(schemas))
	for _, s := range schemas {
		go func() {
			su := srcURL + "&search_path=" + s
			du := dstURL + "&search_path=" + s
			src, srcD := perfOpen(t, su)
			dst, dstD := perfOpen(t, du)
			if _, err := dst.Exec("CREATE SCHEMA IF NOT EXISTS " + s); err != nil {
				errs <- err
				return
			}
			var last int64
			errs <- Copy(context.Background(), Options{Source: src, SourceDialect: srcD, Target: dst, TargetDialect: dstD,
				Tables: []string{"wide"}, Job: "schemas/" + s, Progress: func(p Progress) {
					if p.Note == "" {
						total.Add(p.Rows - last)
						last = p.Rows
					}
				}})
		}()
	}
	for range schemas {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	d := time.Since(start)
	peak := stop()
	report(t, map[string]any{"test": "schemas", "schemas": len(schemas), "rows": total.Load(), "seconds": d.Seconds(),
		"rows_per_s": float64(total.Load()) / d.Seconds(), "peak_rss_mb": procStatus("VmHWM") >> 20, "peak_heap_inuse_mb": peak >> 20})
}

// TestPerfSeedSchemas splits the wide table into the PERF_SCHEMAS schemas.
func TestPerfSeedSchemas(t *testing.T) {
	db, _ := perfOpen(t, perfEnv(t, "PERF_SEED_URL"))
	schemas := strings.Split(perfEnv(t, "PERF_SCHEMAS"), ",")
	for i, s := range schemas {
		for _, q := range []string{
			`DROP SCHEMA IF EXISTS ` + s + ` CASCADE`,
			`CREATE SCHEMA ` + s,
			fmt.Sprintf(`CREATE TABLE %s.wide AS SELECT * FROM public.wide WHERE id %% %d = %d`, s, len(schemas), i),
			`ALTER TABLE ` + s + `.wide ADD PRIMARY KEY (id)`,
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestPerfCopy copies the wide table and reports rows per second and the
// process's peak memory.
func TestPerfCopy(t *testing.T) {
	opts := perfOptions(t)
	var rows int64
	var peakHeap uint64
	opts.Progress = func(p Progress) {
		if p.Note == "" {
			rows = p.Rows
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		peakHeap = max(peakHeap, ms.HeapInuse)
	}
	start := time.Now()
	if err := Copy(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	perfReport(t, "copy", opts, rows, time.Since(start), peakHeap)
}

// TestPerfFollow runs Sync for PERF_SECONDS while a writer updates,
// inserts and deletes rows of the wide table, sampling the process's
// memory, then checks the target caught up.
func TestPerfFollow(t *testing.T) {
	opts := perfOptions(t)
	secs, _ := strconv.Atoi(perfEnv(t, "PERF_SECONDS"))
	writer, writerD := perfOpen(t, perfEnv(t, "PERF_SRC_URL"))
	f := writerD.Family()
	var applied atomic.Int64
	opts.Progress = func(p Progress) { applied.Add(int64(p.Changes)) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Sync(ctx, opts) }()

	// Wait for the copy to finish before changing rows.
	for {
		st, err := Status(context.Background(), Options{Target: opts.Target, TargetDialect: opts.TargetDialect, TargetURL: opts.TargetURL, Job: opts.Job})
		if err == nil && len(st.Tables) == 1 && st.Tables[0].Done {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("sync stopped during the copy: %v", err)
		case <-time.After(2 * time.Second):
		}
	}
	var written atomic.Int64
	stopWriter := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		next := int64(10_000_000)
		for {
			select {
			case <-stopWriter:
				writerDone <- nil
				return
			default:
			}
			tx, err := writer.Begin()
			if err != nil {
				writerDone <- err
				return
			}
			for range 50 {
				id := rand.Int64N(1_000_000) + 1
				if _, err := tx.Exec("UPDATE wide SET a = a + 1, h = "+placeholder(f, 1)+" WHERE id = "+placeholder(f, 2), fmt.Sprintf("updated %d", time.Now().UnixNano()), id); err != nil {
					_ = tx.Rollback()
					writerDone <- err
					return
				}
			}
			next++
			if _, err := tx.Exec("INSERT INTO wide (id, a, b, c, d, e, h, body) VALUES ("+placeholder(f, 1)+", 1, 2, 3.5, 4.5, "+map[bool]string{true: "1", false: "true"}[f == "sqlserver" || f == "mysql"]+", 'new', 'body')", next); err != nil {
				_ = tx.Rollback()
				writerDone <- err
				return
			}
			if _, err := tx.Exec("DELETE FROM wide WHERE id = "+placeholder(f, 1), next-5); err != nil {
				_ = tx.Rollback()
				writerDone <- err
				return
			}
			if err := tx.Commit(); err != nil {
				writerDone <- err
				return
			}
			written.Add(52)
			time.Sleep(20 * time.Millisecond)
		}
	}()

	var samples []map[string]any
	start := time.Now()
	for time.Since(start) < time.Duration(secs)*time.Second {
		select {
		case err := <-done:
			t.Fatalf("sync stopped: %v", err)
		case err := <-writerDone:
			t.Fatalf("writer: %v", err)
		case <-time.After(15 * time.Second):
		}
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		samples = append(samples, map[string]any{"s": int(time.Since(start).Seconds()), "rss_mb": procStatus("VmRSS") >> 20,
			"heap_mb": ms.HeapInuse >> 20, "goroutines": runtime.NumGoroutine(), "written": written.Load(), "applied": applied.Load()})
	}
	close(stopWriter)
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	catchUp := time.Now()
	opts.Once = true
	opts.Progress = func(p Progress) { applied.Add(int64(p.Changes)) }
	if err := Sync(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	report(t, map[string]any{"test": "follow", "src": opts.SourceDialect.Name(), "dst": perfEnv(t, "PERF_DST_NAME"),
		"seconds": secs, "written": written.Load(), "applied": applied.Load(), "catch_up_s": time.Since(catchUp).Seconds(),
		"peak_rss_mb": procStatus("VmHWM") >> 20, "samples": samples})
}
