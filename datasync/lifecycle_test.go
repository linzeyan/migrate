package datasync

import (
	"context"
	"fmt"
	"os"
	osexec "os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

// eachFollower runs fn for every follower source with one target each, a
// different engine than the source, so every engine is a target once.
func eachFollower(t *testing.T, fn func(t *testing.T, src, dst testdb.Target)) {
	t.Helper()
	for i, s := range followers {
		d := engines[(i+1)%len(engines)]
		t.Run(s+"_to_"+d, func(t *testing.T) { fn(t, openSource(t, s), testdb.Open(t, d)) })
	}
}

// leftovers lists what Sync adds to a source to follow it that is still
// there.
func leftovers(t *testing.T, src testdb.Target) []string {
	t.Helper()
	var q string
	switch fam(src) {
	case "postgres":
		q = `SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'migrate\_sync\_%' AND database = current_database()
			UNION ALL SELECT pubname FROM pg_publication WHERE pubname LIKE 'migrate\_sync\_%'`
	case "sqlserver":
		q = `SELECT capture_instance FROM cdc.change_tables UNION ALL SELECT name FROM sys.tables WHERE name = '` + MarkerTable + `'`
	case "sqlite":
		q = `SELECT name FROM sqlite_master WHERE name LIKE 'migrate\_sync\_%' ESCAPE '\'`
	default:
		return nil
	}
	rows, err := src.DB.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

func status(t *testing.T, dst testdb.Target) JobStatus {
	t.Helper()
	st, err := Status(context.Background(), Options{Target: dst.DB, TargetDialect: dst.Dialect})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestStatusAndDropWithTheSource follows a source, checks Status reports
// the copy and the changes, then drops the job with the source: the slot,
// capture or triggers Sync added there must be gone, and the next run
// copies every table again.
func TestStatusAndDropWithTheSource(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		if st := status(t, dst); st.Following || len(st.Tables) != 0 {
			t.Fatalf("status before any run: %+v", st)
		}
		createFollowTables(t, src, 30)
		opts := syncOpts(src, dst, 7)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		st := status(t, dst)
		want := map[string]int64{"items": 30, "pairs": 3}
		if !st.Following || st.Position == "" || len(st.Tables) != 2 {
			t.Fatalf("status after the copy: %+v", st)
		}
		for _, tb := range st.Tables {
			if !tb.Done || tb.Rows != want[tb.Table] || tb.Updated.IsZero() {
				t.Fatalf("status of %s: %+v", tb.Table, tb)
			}
		}
		before := st.Changes
		changeRows(t, src, 1)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if st := status(t, dst); st.Changes <= before || st.Position == "" {
			t.Fatalf("status after changes: %+v, %d changes before", st, before)
		}
		requireSame(t, src, dst, "items", "pairs")

		if fam(src) != "mysql" && len(leftovers(t, src)) == 0 {
			t.Fatal("found nothing Sync added to the source; the check below proves nothing")
		}
		if err := Drop(context.Background(), Options{Target: dst.DB, TargetDialect: dst.Dialect, Source: src.DB, SourceDialect: src.Dialect}); err != nil {
			t.Fatal(err)
		}
		if l := leftovers(t, src); len(l) != 0 {
			t.Fatalf("left on the source after drop: %v", l)
		}
		if st := status(t, dst); st.Following || len(st.Tables) != 0 {
			t.Fatalf("status after drop: %+v", st)
		}

		// Rows the source deletes while no job follows it stay on the
		// target, so the tables go too, as after a table changes shape.
		exec(t, dst, `DROP TABLE items`, `DROP TABLE pairs`)
		changeRows(t, src, 2)
		copied := map[string]bool{}
		opts.Progress = func(p Progress) { copied[p.Table] = true }
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if !copied["items"] || !copied["pairs"] {
			t.Fatalf("the run after drop copied only %v", copied)
		}
		requireSame(t, src, dst, "items", "pairs")
	})
}

// writeUntil changes the source until stop closes: inserts, updates and
// deletes of items and pairs, a millisecond apart. It returns the first
// error.
func writeUntil(src testdb.Target, stop chan struct{}) error {
	for i := 1; ; i++ {
		select {
		case <-stop:
			return nil
		default:
		}
		id := 100000 + i
		stmts := []string{
			fmt.Sprintf(`INSERT INTO items (id, name, qty, price, note) VALUES (%d, 'w %d', %d, %d.5, NULL)`, id, i, i, i%1000),
			fmt.Sprintf(`UPDATE items SET qty = qty + 1, note = 'w %d' WHERE id = %d`, i, 1+i%300),
			fmt.Sprintf(`INSERT INTO pairs (a, b, v) VALUES ('w', %d, 'w')`, i),
		}
		if i%3 == 0 {
			stmts = append(stmts, fmt.Sprintf(`DELETE FROM items WHERE id = %d`, id-2), fmt.Sprintf(`UPDATE pairs SET v = 'u %d' WHERE a = 'w' AND b = %d`, i, i-1))
		}
		if i%7 == 0 {
			stmts = append(stmts, fmt.Sprintf(`DELETE FROM pairs WHERE a = 'w' AND b = %d`, i-5))
		}
		for _, s := range stmts {
			if _, err := src.DB.Exec(s); err != nil {
				return fmt.Errorf("%s: %w", s, err)
			}
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSyncCatchesUpWithAWriterThatNeverPauses keeps writing to the source
// from before Sync starts, through the copy and while Sync follows; once
// the writer stops, the target must become the same as the source.
func TestSyncCatchesUpWithAWriterThatNeverPauses(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createFollowTables(t, src, 300)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var werr error
		wg.Add(1)
		go func() { defer wg.Done(); werr = writeUntil(src, stop) }()
		stopWriter := func() {
			t.Helper()
			select {
			case <-stop:
				return
			default:
			}
			close(stop)
			wg.Wait()
			if werr != nil {
				t.Fatal(werr)
			}
		}
		defer stopWriter()

		opts := syncOpts(src, dst, 20)
		opts.Once = false
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- Sync(ctx, opts) }()
		waitForTable(t, dst, "pairs", done)
		time.Sleep(2 * time.Second)
		stopWriter()

		deadline := time.Now().Add(60 * time.Second)
		for {
			m := mismatch(t, src, dst, "items") + mismatch(t, src, dst, "pairs")
			if m == "" {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("Sync returned early: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal(m)
			}
			time.Sleep(200 * time.Millisecond)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// TestHelperSync is the process TestSyncSurvivesKill9WhileFollowing kills;
// it does nothing unless started by that test.
func TestHelperSync(t *testing.T) {
	src, dst := os.Getenv("DATASYNC_HELPER_FOLLOW_SRC"), os.Getenv("DATASYNC_HELPER_FOLLOW_DST")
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
	if err := Sync(context.Background(), Options{Source: s, SourceDialect: sd, SourceURL: src, Target: d, TargetDialect: dd, Batch: 3}); err != nil {
		t.Fatal(err)
	}
}

// TestSyncSurvivesKill9WhileFollowing kills a process that follows a
// source, changes the source while nothing follows it, and requires the
// next run to bring the target to the same state as the source.
func TestSyncSurvivesKill9WhileFollowing(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createFollowTables(t, src, 30)
		cmd := osexec.Command(os.Args[0], "-test.run=^TestHelperSync$", "-test.count=1")
		cmd.Env = append(os.Environ(), "DATASYNC_HELPER_FOLLOW_SRC="+src.URL, "DATASYNC_HELPER_FOLLOW_DST="+dst.URL)
		var out strings.Builder
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var waitErr error
		exited := make(chan struct{})
		go func() { waitErr = cmd.Wait(); close(exited) }()
		kill := func() {
			_ = cmd.Process.Kill()
			<-exited
		}
		done := make(chan error, 1)
		go func() {
			<-exited
			done <- fmt.Errorf("helper exited: %v\n%s", waitErr, out.String())
		}()
		waitForTable(t, dst, "pairs", done)
		changeRows(t, src, 1)
		deadline := time.Now().Add(30 * time.Second)
		for mismatch(t, src, dst, "items")+mismatch(t, src, dst, "pairs") != "" {
			if time.Now().After(deadline) {
				kill()
				t.Fatalf("the helper did not apply the changes: %s\n%s", mismatch(t, src, dst, "items"), out.String())
			}
			time.Sleep(100 * time.Millisecond)
		}
		changeRows(t, src, 2)
		time.Sleep(300 * time.Millisecond)
		kill()
		changeRows(t, src, 3)

		if err := Sync(context.Background(), syncOpts(src, dst, 3)); err != nil {
			t.Fatal(err)
		}
		requireSame(t, src, dst, "items", "pairs")
	})
}

func TestCheckSyncChangesNothing(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createFollowTables(t, src, 3)
		opts := syncOpts(src, dst, 7)
		if err := CheckSync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if l := leftovers(t, src); len(l) != 0 {
			t.Fatalf("check left on the source: %v", l)
		}
		if st := status(t, dst); st.Following || len(st.Tables) != 0 {
			t.Fatalf("check wrote to the target: %+v", st)
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := Drop(context.Background(), opts); err != nil {
				t.Errorf("drop after the capture was lost: %v", err)
			}
			if l := leftovers(t, src); len(l) != 0 {
				t.Errorf("drop after the capture was lost left on the source: %v", l)
			}
		})
		if err := CheckSync(context.Background(), opts); err != nil {
			t.Fatalf("check after a sync: %v", err)
		}
		var lose string
		switch fam(src) {
		case "postgres":
			lose = `DROP PUBLICATION ` + leftovers(t, src)[1]
		case "sqlite":
			lose = `DROP TRIGGER ` + leftovers(t, src)[1]
		default:
			return
		}
		exec(t, src, lose)
		if err := CheckSync(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "cannot follow changes") {
			t.Fatalf("check after the capture was lost: %v", err)
		}
	})
}

func TestCheckFindsTargetTablesItCannotUse(t *testing.T) {
	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "sqlite")
	createOrders(t, src)
	exec(t, dst, `CREATE TABLE orders (id int PRIMARY KEY, status varchar(20))`)
	opts := Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect,
		TargetAdd: map[string]Computed{"orders.flag": {Expr: "1"}}}
	err := Check(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "orders has no column qty") || !strings.Contains(err.Error(), "orders has no column flag") {
		t.Fatalf("got %v", err)
	}
}
