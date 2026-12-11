package datasync

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// msFeed reads changes from SQL Server's change data capture: one capture
// instance per synced table, filled by SQL Server Agent's capture job.
// Positions are LSNs in hex.
type msFeed struct {
	src    *endpoint
	cross  bool
	tables []*table
	inst   map[*table]string
	poll   time.Duration
	// markerInst is the capture instance of MarkerTable.
	markerInst string
	// reset makes a table's checkpoint say nothing is copied yet.
	reset func(*table) error
}

// MarkerTable is the table Sync creates in a SQL Server source and
// captures, to write a row to when it needs to know that the capture job
// has read the log up to now.
const MarkerTable = "migrate_sync_marker"

func newMSFeed(ctx context.Context, src *endpoint, tables []*table, pos string, cross bool, copied func(*table) bool, reset func(*table) error) (*msFeed, error) {
	f := &msFeed{src: src, cross: cross, tables: tables, inst: map[*table]string{}, poll: time.Second, reset: reset}
	if pos != "" {
		if err := f.enable(ctx, copied); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func (f *msFeed) check(ctx context.Context, pos string, copied func(*table) bool) []string {
	var problems []string
	var agent sql.NullString
	err := f.src.conn.QueryRowContext(ctx, `SELECT TOP (1) status_desc FROM sys.dm_server_services WHERE servicename LIKE N'SQL Server Agent%'`).Scan(&agent)
	if err == nil && agent.String != "Running" {
		problems = append(problems, "SQL Server Agent is not running, and change data capture needs it (SQL Server Express has no Agent; use --copy-only)")
	}
	var enabled bool
	var sysadmin, owner sql.NullInt64
	if err := f.src.conn.QueryRowContext(ctx, `SELECT is_cdc_enabled, IS_SRVROLEMEMBER('sysadmin'), IS_MEMBER('db_owner') FROM sys.databases WHERE name = DB_NAME()`).
		Scan(&enabled, &sysadmin, &owner); err != nil {
		return append(problems, err.Error())
	}
	if !enabled && sysadmin.Int64 != 1 {
		problems = append(problems, "change data capture is off for this database, and turning it on needs sysadmin")
	}
	for _, t := range f.tables {
		inst, err := f.instance(ctx, t)
		if err != nil {
			return append(problems, err.Error())
		}
		switch {
		case inst == "" && pos != "" && copied(t):
			problems = append(problems, lostCapture(t).Error())
		case inst == "" && owner.Int64 != 1 && sysadmin.Int64 != 1:
			problems = append(problems, t.id()+": capturing its changes needs db_owner")
		case inst == "":
			if err := f.checkLOBLimit(ctx, t); err != nil {
				problems = append(problems, err.Error())
			}
		}
	}
	return problems
}

// enable turns on change data capture for the database and every synced
// table that has no capture instance yet.
func (f *msFeed) enable(ctx context.Context, copied func(*table) bool) error {
	var agent sql.NullString
	err := f.src.conn.QueryRowContext(ctx, `SELECT TOP (1) status_desc FROM sys.dm_server_services WHERE servicename LIKE N'SQL Server Agent%'`).Scan(&agent)
	if err == nil && agent.String != "Running" {
		return errors.New("cannot follow changes: SQL Server Agent is not running, and change data capture needs it (SQL Server Express has no Agent; use --copy-only)")
	}
	var enabled bool
	if err := f.src.conn.QueryRowContext(ctx, `SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()`).Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		if _, err := f.src.conn.ExecContext(ctx, `EXEC sys.sp_cdc_enable_db`); err != nil {
			return fmt.Errorf("enable change data capture (needs sysadmin): %w", err)
		}
	}
	if _, err := f.src.conn.ExecContext(ctx, `IF OBJECT_ID(QUOTENAME(SCHEMA_NAME()) + '.`+MarkerTable+`') IS NULL
		CREATE TABLE `+MarkerTable+` (id int NOT NULL PRIMARY KEY, nonce varchar(32) NOT NULL)`); err != nil {
		return fmt.Errorf("create %s: %w", MarkerTable, err)
	}
	var err2 error
	if f.markerInst, err2 = f.capture(ctx, &table{name: MarkerTable}); err2 != nil {
		return err2
	}
	for _, t := range f.tables {
		if copied(t) {
			inst, err := f.instance(ctx, t)
			if err != nil {
				return err
			}
			if inst == "" {
				return lostCapture(t)
			}
			captured, err := queryStrings(ctx, f.src.conn, `SELECT cc.column_name FROM cdc.captured_columns cc
				JOIN cdc.change_tables ct ON ct.object_id = cc.object_id WHERE ct.capture_instance = @p1`, inst)
			if err != nil {
				return err
			}
			var added []string
			for _, c := range t.sourceCols() {
				if !slices.Contains(captured, c.name) {
					added = append(added, c.name)
				}
			}
			if len(added) > 0 {
				if err := f.recapture(ctx, t); err != nil {
					return err
				}
				t.recopy = true
				continue
			}
		}
		inst, err := f.capture(ctx, t)
		if err != nil {
			return err
		}
		f.inst[t] = inst
	}
	return nil
}

// capture returns the capture instance of a table, enabling change data
// capture for it when it has none.
func (f *msFeed) capture(ctx context.Context, t *table) (string, error) {
	inst, err := f.instance(ctx, t)
	if err != nil || inst != "" {
		return inst, err
	}
	if err := f.checkLOBLimit(ctx, t); err != nil {
		return "", err
	}
	if err := f.enableTable(ctx, t, captureName(t, 0)); err != nil {
		return "", err
	}
	return f.instance(ctx, t)
}

// schemaOf is the schema of t on the source.
func (f *msFeed) schemaOf(ctx context.Context, t *table) string {
	if t.schema != "" {
		return t.schema
	}
	return schemaOf(ctx, f.src)
}

func (f *msFeed) enableTable(ctx context.Context, t *table, inst string) error {
	if _, err := f.src.conn.ExecContext(ctx, `EXEC sys.sp_cdc_enable_table @source_schema = @p1, @source_name = @p2, @role_name = NULL, @capture_instance = @p3`,
		f.schemaOf(ctx, t), t.name, inst); err != nil {
		return fmt.Errorf("enable change data capture for %s: %w", t.id(), err)
	}
	return nil
}

// recapture gives t a new capture instance, which captures the columns t
// has now, and removes the one Sync created before: an instance never
// captures columns added after it was created. The table's checkpoint is
// reset first, so it is copied again even if the sync stops right after:
// the changes still in the old instance are lost with it.
func (f *msFeed) recapture(ctx context.Context, t *table) error {
	if err := f.reset(t); err != nil {
		return err
	}
	if err := f.checkLOBLimit(ctx, t); err != nil {
		return err
	}
	old, err := f.instance(ctx, t)
	if err != nil {
		return err
	}
	next := captureName(t, 0)
	if old == next {
		next = captureName(t, 1)
	}
	if err := f.enableTable(ctx, t, next); err != nil {
		return err
	}
	if old == captureName(t, 0) || old == captureName(t, 1) {
		if _, err := f.src.conn.ExecContext(ctx, `EXEC sys.sp_cdc_disable_table @source_schema = @p1, @source_name = @p2, @capture_instance = @p3`,
			f.schemaOf(ctx, t), t.name, old); err != nil {
			return fmt.Errorf("stop capturing %s with %s: %w", t.id(), old, err)
		}
	}
	f.inst[t] = next
	return nil
}

// captureName names the capture instances Sync creates, so that Drop can
// tell them from ones it found: n is 0, or 1 for the second instance
// change data capture allows a table, which recapture alternates with. A
// table of Options.Schemas has its schema in the name, as tables of the
// same name in two schemas each have one, and a hash of both, as a_b.c and
// a.b_c would otherwise get the same name.
func captureName(t *table, n int) string {
	table := t.name
	if t.schema != "" {
		sum := sha256.Sum256([]byte(t.schema + "\x00" + t.name))
		table = t.schema + "_" + t.name + "_" + hex.EncodeToString(sum[:4])
	}
	name, suffix := StateTable+"_"+table, ""
	if n > 0 {
		suffix = fmt.Sprintf("#%d", n+1)
	}
	if len(name)+len(suffix) > 100 {
		sum := sha256.Sum256([]byte(table))
		name = StateTable + "_" + hex.EncodeToString(sum[:16])
	}
	return name + suffix
}

func schemaOf(ctx context.Context, e *endpoint) string {
	var s string
	_ = e.conn.QueryRowContext(ctx, `SELECT SCHEMA_NAME()`).Scan(&s)
	return s
}

func (f *msFeed) instance(ctx context.Context, t *table) (string, error) {
	var inst sql.NullString
	err := f.src.conn.QueryRowContext(ctx, `SELECT TOP (1) capture_instance FROM cdc.change_tables
		WHERE source_object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2)) ORDER BY create_date DESC`, f.schemaOf(ctx, t), t.name).Scan(&inst)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return inst.String, err
}

// checkLOBLimit refuses to capture a table with large-value columns while
// the server's 'max text repl size' would make writes of longer values to
// it fail once it is captured.
func (f *msFeed) checkLOBLimit(ctx context.Context, t *table) error {
	var limit int64
	if err := f.src.conn.QueryRowContext(ctx, `SELECT CAST(value_in_use AS bigint) FROM sys.configurations WHERE name = 'max text repl size (B)'`).Scan(&limit); err != nil {
		return err
	}
	if limit == -1 {
		return nil
	}
	var cols []string
	for _, c := range t.sourceCols() {
		n := strings.ToLower(c.native)
		if strings.HasSuffix(n, "(max)") || n == "text" || n == "ntext" || n == "image" || n == "xml" {
			cols = append(cols, c.name)
		}
	}
	if len(cols) == 0 {
		return nil
	}
	return fmt.Errorf("%s: once change data capture is on, writing a value longer than %d bytes to %s fails, as the server's 'max text repl size' is %d; "+
		"run EXEC sp_configure 'max text repl size', -1; RECONFIGURE first", t.id(), limit, strings.Join(cols, ", "), limit)
}

// logEnd is the LSN the database's log ends at now.
func (f *msFeed) logEnd(ctx context.Context) ([]byte, error) {
	var s string
	if err := f.src.conn.QueryRowContext(ctx, `SELECT log_end_lsn FROM sys.dm_db_log_stats(DB_ID())`).Scan(&s); err != nil {
		return nil, err
	}
	return parseMSLSN(s)
}

// parseMSLSN reads an LSN written as "0000002A:00000110:0001", or in hex.
func parseMSLSN(s string) ([]byte, error) {
	b, err := hex.DecodeString(strings.ReplaceAll(strings.TrimRight(s, "\x00 "), ":", ""))
	if err != nil || len(b) != 10 {
		return nil, fmt.Errorf("invalid LSN %q", s)
	}
	return b, nil
}

func (f *msFeed) start(ctx context.Context) (string, error) {
	if err := f.enable(ctx, func(*table) bool { return false }); err != nil {
		return "", err
	}
	end, err := f.logEnd(ctx)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(end), nil
}

// marker writes a nonce to MarkerTable; read stops once the capture job
// has captured that write and every change before it has been applied.
func (f *msFeed) marker(ctx context.Context) (string, error) {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	nonce := hex.EncodeToString(b)
	_, err := f.src.conn.ExecContext(ctx, `UPDATE `+MarkerTable+` SET nonce = @p1 WHERE id = 1;
		IF @@ROWCOUNT = 0 INSERT INTO `+MarkerTable+` (id, nonce) VALUES (1, @p1)`, nonce)
	return nonce, err
}

func (f *msFeed) read(ctx context.Context, from, until string, batch int, apply func(changeBatch) error) error {
	pos, err := parseMSLSN(from)
	if err != nil {
		return err
	}
	var end []byte
	b := newBatcher(from, batch, apply)
	if err := f.checkRetention(ctx, pos); err != nil {
		return err
	}
	for {
		var max []byte
		if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_max_lsn()`).Scan(&max); err != nil {
			return err
		}
		ready, err := f.started(ctx)
		if err != nil {
			return err
		}
		if ready && bytes.Compare(max, pos) > 0 && (end == nil || bytes.Compare(pos, end) < 0) {
			var to []byte
			if err := f.src.conn.QueryRowContext(ctx, `SELECT MAX(start_lsn) FROM (SELECT TOP (@p1) start_lsn FROM cdc.lsn_time_mapping
				WHERE start_lsn > @p2 AND start_lsn <= @p3 ORDER BY start_lsn) x`, batch, pos, max).Scan(&to); err != nil {
				return err
			}
			if to == nil {
				to = max
			}
			if err := f.checkDDL(ctx, pos, to); err != nil {
				return err
			}
			for _, t := range f.tables {
				if err := f.changes(ctx, t, pos, to, b); err != nil {
					return err
				}
			}
			if err := b.commit(hex.EncodeToString(to)); err != nil {
				return err
			}
			if err := b.flush(); err != nil {
				return err
			}
			pos = to
			continue
		}
		if until != "" && end == nil {
			err := f.src.conn.QueryRowContext(ctx, `SELECT TOP (1) __$start_lsn FROM cdc.`+quoteIdent("sqlserver", f.markerInst+"_CT")+
				` WHERE nonce = @p1 AND __$operation IN (2, 4)`, until).Scan(&end)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		if end != nil && bytes.Compare(pos, end) >= 0 {
			return b.flush()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.poll):
		}
	}
}

// started says the capture job has started every table's capture instance:
// until then an instance has no lowest LSN, and reading it fails.
func (f *msFeed) started(ctx context.Context) (bool, error) {
	for _, t := range f.tables {
		var low []byte
		if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_min_lsn(@p1)`, f.inst[t]).Scan(&low); err != nil {
			return false, err
		}
		if !slices.ContainsFunc(low, func(b byte) bool { return b != 0 }) {
			return false, nil
		}
	}
	return true, nil
}

// checkRetention stops a job whose position the cleanup job has already
// removed changes after.
func (f *msFeed) checkRetention(ctx context.Context, pos []byte) error {
	for _, t := range f.tables {
		var low []byte
		var created time.Time
		if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_min_lsn(@p1), create_date FROM cdc.change_tables WHERE capture_instance = @p1`,
			f.inst[t]).Scan(&low, &created); err != nil {
			return err
		}
		var at sql.NullTime
		if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_map_lsn_to_time(@p1)`, pos).Scan(&at); err != nil {
			return err
		}
		if bytes.Compare(low, pos) > 0 && at.Valid && at.Time.After(created) {
			return fmt.Errorf("%s: the changes after this job's position were already cleaned up by change data capture's retention; sync drop the job and copy again", t.id())
		}
	}
	return nil
}

func (f *msFeed) checkDDL(ctx context.Context, from, to []byte) error {
	var n int
	var stmt sql.NullString
	if err := f.src.conn.QueryRowContext(ctx, `SELECT COUNT(*), MAX(CAST(ddl_command AS nvarchar(200))) FROM cdc.ddl_history WHERE ddl_lsn > @p1 AND ddl_lsn <= @p2`,
		from, to).Scan(&n, &stmt); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	err := reshaped(ctx, f.src, f.cross, f.tables, abbrev(stmt.String))
	if grew, ok := err.(*schemaChange); ok {
		i := slices.IndexFunc(f.tables, func(t *table) bool { return t.id() == grew.table })
		if err := f.recapture(ctx, f.tables[i]); err != nil {
			return err
		}
	}
	return err
}

// changes adds the keys of t's rows that changed in (from, to].
func (f *msFeed) changes(ctx context.Context, t *table, from, to []byte, b *batcher) error {
	inst := f.inst[t]
	var low []byte
	if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_min_lsn(@p1)`, inst).Scan(&low); err != nil {
		return err
	}
	var lo []byte
	if err := f.src.conn.QueryRowContext(ctx, `SELECT sys.fn_cdc_increment_lsn(@p1)`, from).Scan(&lo); err != nil {
		return err
	}
	if bytes.Compare(low, lo) > 0 {
		lo = low
	}
	if bytes.Compare(lo, to) > 0 {
		return nil
	}
	cols := make([]string, len(t.key))
	for i, k := range t.key {
		cols[i] = k.expr
		if cols[i] == "" {
			cols[i] = quoteIdent("sqlserver", k.name)
		}
	}
	rows, err := f.src.conn.QueryContext(ctx, `SELECT `+strings.Join(cols, ", ")+` FROM cdc.`+quoteIdent("sqlserver", "fn_cdc_get_all_changes_"+inst)+
		`(@p1, @p2, N'all update old') ORDER BY __$start_lsn, __$seqval, __$operation`, lo, to)
	if err != nil {
		return fmt.Errorf("%s: read changes: %w", t.id(), err)
	}
	defer rows.Close()
	for rows.Next() {
		key := make([]any, len(t.key))
		ptrs := make([]any, len(key))
		for i := range key {
			ptrs[i] = &key[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		for i, k := range t.key {
			if v, ok := key[i].([]byte); ok && k.kind != kindBytes {
				key[i] = string(v)
			}
		}
		b.add(change{t: t, key: key})
	}
	return rows.Err()
}

func (f *msFeed) committed(context.Context, string) error { return nil }

func (f *msFeed) close() error { return nil }
