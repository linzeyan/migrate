package datasync

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Drop forgets a job: its checkpoints on the target, so the next run copies
// every table again (tables and rows already copied stay). When
// Options.Source is set it also removes what Sync added to the source to
// follow the job's changes: the PostgreSQL replication slot and
// publication, the SQL Server capture instances it created, the SQLite
// triggers and log table. Only Target, TargetDialect, Job and, optionally,
// Source and SourceDialect are used.
func Drop(ctx context.Context, opts Options) error {
	if opts.Job == "" {
		opts.Job = DefaultJob
	}
	dst, err := open(ctx, opts.Target, opts.TargetDialect)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	defer dst.conn.Close()
	ok, err := tableExists(ctx, dst, StateTable)
	if err != nil || !ok {
		return err
	}
	states, err := loadStates(ctx, dst, opts.Job)
	if err != nil {
		return err
	}
	if opts.Source != nil {
		src, err := open(ctx, opts.Source, opts.SourceDialect)
		if err != nil {
			return fmt.Errorf("source: %w", err)
		}
		defer src.conn.Close()
		var tables []string
		for name := range states {
			if name != changesRow {
				tables = append(tables, name)
			}
		}
		if ch, ok := states[changesRow]; ok {
			if err := release(ctx, src, ch.pos, tables); err != nil {
				return fmt.Errorf("source: %w", err)
			}
		}
	}
	_, err = dst.conn.ExecContext(ctx, `DELETE FROM `+quoteIdent(dst.family, StateTable)+` WHERE job = `+placeholder(dst.family, 1), opts.Job)
	return err
}

// release removes what a feed added to the source for a job at pos.
func release(ctx context.Context, src *endpoint, pos string, tables []string) error {
	q := func(s string) string { return quoteIdent(src.family, s) }
	exec := func(stmt string, args ...any) error {
		_, err := src.conn.ExecContext(ctx, stmt, args...)
		return err
	}
	switch src.family {
	case "postgres":
		slot, _, err := parsePGPos(pos)
		if err != nil {
			return err
		}
		var active bool
		for wait := 0; wait < 50; wait++ {
			err = src.conn.QueryRowContext(ctx, `SELECT active FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&active)
			if err != nil || !active {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		switch {
		case err == sql.ErrNoRows:
		case err != nil:
			return err
		case active:
			return fmt.Errorf("replication slot %s is in use; stop the sync that reads it first", slot)
		default:
			if err := exec(`SELECT pg_drop_replication_slot($1)`, slot); err != nil {
				return err
			}
		}
		return exec(`DROP PUBLICATION IF EXISTS ` + q(slot))
	case "sqlserver":
		for _, t := range append(tables, MarkerTable) {
			if t == MarkerTable {
				var others int
				if err := src.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM cdc.change_tables WHERE LEFT(capture_instance, @p1) = @p2 AND capture_instance <> @p3`,
					len(StateTable)+1, StateTable+"_", captureName(MarkerTable)).Scan(&others); err != nil {
					return err
				}
				if others > 0 {
					return nil
				}
			}
			inst := captureName(t)
			var n int
			if err := src.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance = @p1`, inst).Scan(&n); err != nil {
				return err
			}
			if n > 0 {
				if err := exec(`EXEC sys.sp_cdc_disable_table @source_schema = @p1, @source_name = @p2, @capture_instance = @p3`, schemaOf(ctx, src), t, inst); err != nil {
					return fmt.Errorf("stop capturing %s: %w", t, err)
				}
			}
		}
		return exec(`IF OBJECT_ID(QUOTENAME(SCHEMA_NAME()) + '.` + MarkerTable + `') IS NOT NULL DROP TABLE ` + MarkerTable)
	case "sqlite":
		id, _, err := parseSQLitePos(pos)
		if err != nil {
			return err
		}
		f := &sqliteFeed{id: id}
		names, err := queryStrings(ctx, src.conn, `SELECT name FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ?) = ?`,
			len(f.logTable())+1, f.logTable()+"_")
		if err != nil {
			return err
		}
		for _, n := range names {
			if err := exec(`DROP TRIGGER IF EXISTS ` + q(n)); err != nil {
				return err
			}
		}
		return exec(`DROP TABLE IF EXISTS ` + q(f.logTable()))
	}
	return nil
}

// TableStatus is how far a job got with one table.
type TableStatus struct {
	Table string
	// Rows copied so far.
	Rows int64
	// Done is set once the table is copied.
	Done    bool
	Updated time.Time
}

// JobStatus is how far a job got on a target.
type JobStatus struct {
	Job    string
	Tables []TableStatus
	// Following is set for a job run by Sync; Position, Changes and
	// ChangesUpdated describe the changes it applied.
	Following bool
	// Position is where in the source's change log the job is, in the
	// source's own terms: a binary log file and offset, a slot and LSN, an
	// LSN, a log table and sequence number.
	Position       string
	Changes        int64
	ChangesUpdated time.Time
}

// Status reports a job's progress, as recorded on the target. A job that
// never ran there has no tables and is not Following.
func Status(ctx context.Context, opts Options) (JobStatus, error) {
	if opts.Job == "" {
		opts.Job = DefaultJob
	}
	out := JobStatus{Job: opts.Job}
	dst, err := open(ctx, opts.Target, opts.TargetDialect)
	if err != nil {
		return out, err
	}
	defer dst.conn.Close()
	if ok, err := tableExists(ctx, dst, StateTable); err != nil || !ok {
		return out, err
	}
	rows, err := dst.conn.QueryContext(ctx, `SELECT tbl, done, last_key, row_count, updated_at FROM `+quoteIdent(dst.family, StateTable)+
		` WHERE job = `+placeholder(dst.family, 1)+` ORDER BY tbl`, opts.Job)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var tbl string
		var done, updated any
		var key sql.NullString
		var n int64
		if err := rows.Scan(&tbl, &done, &key, &n, &updated); err != nil {
			return out, err
		}
		at, err := normalize(kindTimestampTZ, updated)
		if err != nil {
			return out, err
		}
		if tbl == changesRow {
			out.Following, out.Position, out.Changes, out.ChangesUpdated = true, key.String, n, at.(time.Time)
			continue
		}
		b, err := toBool(done)
		if err != nil {
			return out, err
		}
		out.Tables = append(out.Tables, TableStatus{Table: tbl, Rows: n, Done: b.(bool), Updated: at.(time.Time)})
	}
	return out, rows.Err()
}
