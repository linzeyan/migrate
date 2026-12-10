package datasync

import (
	"context"
	"fmt"
	"os"
	osexec "os/exec"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

// TestHelperCopy is the process TestCopySurvivesKill9 kills; it does
// nothing unless started by that test.
func TestHelperCopy(t *testing.T) {
	src, dst := os.Getenv("DATASYNC_HELPER_SRC"), os.Getenv("DATASYNC_HELPER_DST")
	if src == "" {
		t.Skip("helper process only")
	}
	s, sd, err := dburl.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	d, dd, err := dburl.Open(dst)
	if err != nil {
		t.Fatal(err)
	}
	slow := func(Progress) { time.Sleep(5 * time.Millisecond) }
	if err := Copy(context.Background(), Options{Source: s, SourceDialect: sd, Target: d, TargetDialect: dd, Batch: 50, Progress: slow}); err != nil {
		t.Fatal(err)
	}
}

func TestCopySurvivesKill9(t *testing.T) {
	for _, d := range engines {
		t.Run("sqlite_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, d)
			exec(t, src, `CREATE TABLE events (id INTEGER PRIMARY KEY, payload TEXT)`,
				`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
				 INSERT INTO events SELECT i, printf('event %d %s', i, hex(randomblob(32))) FROM n`)

			cmd := osexec.Command(os.Args[0], "-test.run=^TestHelperCopy$", "-test.count=1")
			cmd.Env = append(os.Environ(), "DATASYNC_HELPER_SRC="+src.URL, "DATASYNC_HELPER_DST="+dst.URL)
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(60 * time.Second)
			for checkpointRows(dst) < 1000 {
				if time.Now().After(deadline) {
					_ = cmd.Process.Kill()
					t.Fatal("the helper made no progress")
				}
				time.Sleep(20 * time.Millisecond)
			}
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			time.Sleep(500 * time.Millisecond)

			var copied int64
			if err := dst.DB.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&copied); err != nil {
				t.Fatal(err)
			}
			saved := checkpointRows(dst)
			if copied != saved || copied >= 20000 {
				t.Fatalf("after kill -9 the target holds %d rows and the checkpoint says %d; they must match and be partial", copied, saved)
			}

			var first Progress
			err := Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
				TargetDialect: dst.Dialect, Batch: 50, Progress: func(p Progress) {
					if first.Table == "" {
						first = p
					}
				}})
			if err != nil {
				t.Fatal(err)
			}
			if first.Rows != saved+50 {
				t.Fatalf("the rerun continues after the %d saved rows: %+v", saved, first)
			}
			got, want := keyedRows(t, dst, "events", "id"), keyedRows(t, src, "events", "id")
			if len(got) != 20000 {
				t.Fatalf("%d rows after resuming", len(got))
			}
			for k, w := range want {
				if got[k]["payload"] != w["payload"] {
					t.Fatalf("event %s differs: %v vs %v", k, got[k], w)
				}
			}
		})
	}
}

func checkpointRows(tg testdb.Target) int64 {
	var n int64
	q := fmt.Sprintf(`SELECT row_count FROM %s WHERE tbl = 'events'`, quoteIdent(fam(tg), StateTable))
	if err := tg.DB.QueryRow(q).Scan(&n); err != nil && !strings.Contains(err.Error(), "no rows") {
		return 0
	}
	return n
}
