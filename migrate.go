// Package migrate applies versioned SQL migrations to a database and keeps
// a history table so it knows what has run, in which batch, and whether a
// file changed after it was applied.
//
// A migration file is named <version>_<name>.sql, where version is normally
// a UTC timestamp (20261208120000). One file holds both directions:
//
//	-- +migrate Up
//	CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL);
//
//	-- +migrate Down
//	DROP TABLE users;
//
// Each migration runs in its own transaction unless its section contains
// "-- +migrate NoTransaction". Statements are split on a semicolon at the
// end of a line; wrap bodies that contain such lines (functions, triggers)
// in "-- +migrate StatementBegin" and "-- +migrate StatementEnd".
//
// Typical use from application code:
//
//	//go:embed migrations/*.sql
//	var migrations embed.FS
//
//	sub, _ := fs.Sub(migrations, "migrations")
//	m, err := migrate.New(db, migrate.Postgres, sub, migrate.Config{})
//	if err != nil {
//		return err
//	}
//	_, err = m.Up(ctx, 0)
package migrate

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"slices"
	"time"
)

// DefaultTable is the history table used when Config.Table is empty.
const DefaultTable = "schema_migrations"

// Config tunes a Migrator. The zero value is ready to use.
type Config struct {
	// Table is the history table name; DefaultTable when empty. It may be
	// schema-qualified ("app.schema_migrations").
	Table string
	// Log receives one line per migration as it runs. Nil means silent.
	Log io.Writer
	// Go adds migrations written in Go. Their versions must not collide
	// with the .sql files.
	Go []GoMigration
}

// Direction says which section of a migration ran.
type Direction string

const (
	DirUp   Direction = "up"
	DirDown Direction = "down"
)

// Result describes one migration that ran.
type Result struct {
	Version   int64
	Name      string
	Direction Direction
	Duration  time.Duration
}

// State is where a migration stands relative to the database.
type State string

const (
	// Applied: recorded in the history table and present on disk.
	Applied State = "applied"
	// Pending: on disk, not yet recorded.
	Pending State = "pending"
	// Missing: recorded in the history table but its file is gone.
	Missing State = "missing"
)

// Status is one row of Migrator.Status.
type Status struct {
	Version   int64
	Name      string
	State     State
	Batch     int
	AppliedAt time.Time
	// Modified is true when an applied file's checksum no longer matches
	// the one recorded when it ran.
	Modified bool
	// OutOfOrder is true for a pending migration older than the newest
	// applied one, typically merged in from another branch. Up still runs it.
	OutOfOrder bool
}

// MigrationError reports the statement that failed.
type MigrationError struct {
	Version   int64
	Name      string
	Direction Direction
	// Statement is the 1-based index of the failing statement; Total is the
	// number of statements in the section. Both are 0 for a Go migration.
	Statement, Total int
	// SQL is the failing statement; empty for a Go migration.
	SQL string
	// Partial is true when work done before the failure was not rolled
	// back: the section ran with NoTransaction, or the database commits DDL
	// implicitly (MySQL, MariaDB). Check the schema before retrying.
	Partial bool
	// PartialReason says why Partial is set.
	PartialReason string
	Err           error
}

func (e *MigrationError) Error() string {
	if e.Statement == 0 {
		msg := fmt.Sprintf("%s %d_%s: %v", e.Direction, e.Version, e.Name, e.Err)
		if e.Partial {
			msg += "\n  " + e.PartialReason + ": changes made before the error were not rolled back"
		}
		return msg
	}
	msg := fmt.Sprintf("%s %d_%s: statement %d of %d: %v", e.Direction, e.Version, e.Name, e.Statement, e.Total, e.Err)
	if e.Partial {
		msg += fmt.Sprintf("\n  %s: statements 1-%d may be applied and were not rolled back", e.PartialReason, e.Statement-1)
	}
	return msg + "\n  " + snippet(e.SQL)
}

func (e *MigrationError) Unwrap() error { return e.Err }

// Migrator runs migrations against one database.
type Migrator struct {
	db         *sql.DB
	d          Dialect
	migrations []*Migration
	byVersion  map[int64]*Migration
	table      string
	log        io.Writer
}

var tableNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// New loads the migrations in the root of fsys (nil for none) plus
// cfg.Go and returns a Migrator. It does not touch the database.
func New(db *sql.DB, d Dialect, fsys fs.FS, cfg Config) (*Migrator, error) {
	table := cfg.Table
	if table == "" {
		table = DefaultTable
	}
	if !tableNameRe.MatchString(table) {
		return nil, fmt.Errorf("invalid history table name %q", table)
	}
	var migs []*Migration
	if fsys != nil {
		var err error
		if migs, err = Load(fsys, d); err != nil {
			return nil, err
		}
	}
	byVersion := make(map[int64]*Migration, len(migs)+len(cfg.Go))
	for _, m := range migs {
		byVersion[m.Version] = m
	}
	for _, g := range cfg.Go {
		m, err := g.migration()
		if err != nil {
			return nil, err
		}
		if prev, dup := byVersion[m.Version]; dup {
			return nil, fmt.Errorf("duplicate version %d: %s and go migration %s", m.Version, prev.Source, m.Name)
		}
		byVersion[m.Version] = m
		migs = append(migs, m)
	}
	slices.SortFunc(migs, func(a, b *Migration) int { return cmpInt64(a.Version, b.Version) })
	return &Migrator{db: db, d: d, migrations: migs, byVersion: byVersion, table: table, log: cfg.Log}, nil
}

// Migrations returns the loaded migrations sorted by version.
func (m *Migrator) Migrations() []*Migration { return m.migrations }

// Up applies pending migrations in version order, all of them when steps is
// 0, otherwise at most steps. Migrations applied by one call share a batch
// number, which Rollback uses.
func (m *Migrator) Up(ctx context.Context, steps int) ([]Result, error) {
	if steps < 0 {
		return nil, fmt.Errorf("steps must be 0 (all) or positive, got %d", steps)
	}
	var res []Result
	err := m.session(ctx, func(conn *sql.Conn) (err error) {
		res, err = m.up(ctx, conn, steps)
		return err
	})
	return res, err
}

// Rollback reverts the last batch when steps is 0, otherwise the last steps
// migrations, newest first.
func (m *Migrator) Rollback(ctx context.Context, steps int) ([]Result, error) {
	if steps < 0 {
		return nil, fmt.Errorf("steps must be 0 (last batch) or positive, got %d", steps)
	}
	var res []Result
	err := m.session(ctx, func(conn *sql.Conn) (err error) {
		res, err = m.rollback(ctx, conn, steps, false)
		return err
	})
	return res, err
}

// Reset reverts every applied migration, newest first.
func (m *Migrator) Reset(ctx context.Context) ([]Result, error) {
	var res []Result
	err := m.session(ctx, func(conn *sql.Conn) (err error) {
		res, err = m.rollback(ctx, conn, 0, true)
		return err
	})
	return res, err
}

// Refresh reverts every applied migration and applies all of them again.
func (m *Migrator) Refresh(ctx context.Context) ([]Result, error) {
	var res []Result
	if err := m.precheck(m.migrations, DirUp); err != nil {
		return nil, err
	}
	err := m.session(ctx, func(conn *sql.Conn) error {
		down, err := m.rollback(ctx, conn, 0, true)
		res = down
		if err != nil {
			return err
		}
		up, err := m.up(ctx, conn, 0)
		res = append(res, up...)
		return err
	})
	return res, err
}

// Fresh drops every table in the current schema (history table included)
// without running Down sections, then applies all migrations. Views, types
// and other objects are left alone.
func (m *Migrator) Fresh(ctx context.Context) ([]Result, error) {
	if err := m.precheck(m.migrations, DirUp); err != nil {
		return nil, err
	}
	var res []Result
	err := m.session(ctx, func(conn *sql.Conn) (err error) {
		if err := m.d.dropAllTables(ctx, conn, m.table); err != nil {
			return fmt.Errorf("drop tables: %w", err)
		}
		if _, err := conn.ExecContext(ctx, `DROP TABLE IF EXISTS `+m.table); err != nil {
			return fmt.Errorf("drop history table: %w", err)
		}
		if err := m.ensureTable(ctx, conn); err != nil {
			return err
		}
		res, err = m.up(ctx, conn, 0)
		return err
	})
	return res, err
}

// Redo reverts the most recently applied migration and applies it again.
func (m *Migrator) Redo(ctx context.Context) ([]Result, error) {
	var res []Result
	err := m.session(ctx, func(conn *sql.Conn) error {
		applied, err := m.applied(ctx, conn)
		if err != nil {
			return err
		}
		last, err := m.rollbackTargets(applied, 1, false)
		if err != nil {
			return err
		}
		if err := m.precheck(last, DirUp); err != nil {
			return err
		}
		down, err := m.rollback(ctx, conn, 1, false)
		res = down
		if err != nil || len(down) == 0 {
			return err
		}
		batch, err := m.nextBatch(ctx, conn)
		if err != nil {
			return err
		}
		r, _, err := m.apply(ctx, conn, m.byVersion[down[0].Version], DirUp, batch)
		if err == nil {
			res = append(res, r)
		}
		return err
	})
	return res, err
}

// Status lists every migration on disk or in the history table, by version.
func (m *Migrator) Status(ctx context.Context) ([]Status, error) {
	var out []Status
	err := m.withConn(ctx, func(conn *sql.Conn) error {
		if err := m.ensureTable(ctx, conn); err != nil {
			return err
		}
		applied, err := m.applied(ctx, conn)
		if err != nil {
			return err
		}
		var newest int64
		for v := range applied {
			newest = max(newest, v)
		}
		for _, mig := range m.migrations {
			s := Status{Version: mig.Version, Name: mig.Name, State: Pending}
			if r, ok := applied[mig.Version]; ok {
				s.State, s.Batch, s.AppliedAt = Applied, r.batch, r.appliedAt
				s.Modified = r.checksum != mig.Checksum
			} else {
				s.OutOfOrder = mig.Version < newest
			}
			out = append(out, s)
		}
		for v, r := range applied {
			if _, ok := m.byVersion[v]; !ok {
				out = append(out, Status{Version: v, Name: r.name, State: Missing, Batch: r.batch, AppliedAt: r.appliedAt})
			}
		}
		slices.SortFunc(out, func(a, b Status) int { return cmpInt64(a.Version, b.Version) })
		return nil
	})
	return out, err
}

type record struct {
	name      string
	batch     int
	checksum  string
	appliedAt time.Time
}

func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func (m *Migrator) withConn(ctx context.Context, fn func(*sql.Conn) error) error {
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(conn)
}

func (m *Migrator) session(ctx context.Context, fn func(*sql.Conn) error) error {
	return m.withConn(ctx, func(conn *sql.Conn) error {
		unlock, err := m.d.lock(ctx, m.db, conn, m.table)
		if err != nil {
			return err
		}
		defer func() {
			if unlock(context.WithoutCancel(ctx)) != nil {
				discard(conn)
			}
		}()
		if err := m.ensureTable(ctx, conn); err != nil {
			return err
		}
		return fn(conn)
	})
}

func (m *Migrator) ensureTable(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, m.d.createTableSQL(m.table)); err != nil {
		return fmt.Errorf("create history table %s: %w", m.table, err)
	}
	probe := func(cols string) error {
		rows, err := conn.QueryContext(ctx, `SELECT `+cols+` FROM `+m.table+` WHERE 1 = 0`)
		if err == nil {
			rows.Close()
		}
		return err
	}
	err := probe("version, name, batch, checksum, applied_at, duration_ms")
	if err == nil {
		return nil
	}
	if probe("version, dirty") == nil {
		return fmt.Errorf("history table %s was created by golang-migrate (it has a dirty column); "+
			"choose another table with --table / Config.Table, or drop it after moving its state over", m.table)
	}
	return fmt.Errorf("table %s exists but is not a migrate history table (choose another with --table / Config.Table): %w", m.table, err)
}

func (m *Migrator) applied(ctx context.Context, conn *sql.Conn) (map[int64]record, error) {
	rows, err := conn.QueryContext(ctx, `SELECT version, name, batch, checksum, applied_at FROM `+m.table)
	if err != nil {
		return nil, fmt.Errorf("read history table: %w", err)
	}
	defer rows.Close()
	out := map[int64]record{}
	for rows.Next() {
		var v int64
		var r record
		if err := rows.Scan(&v, &r.name, &r.batch, &r.checksum, &r.appliedAt); err != nil {
			return nil, fmt.Errorf("read history table: %w", err)
		}
		out[v] = r
	}
	return out, rows.Err()
}

func (m *Migrator) nextBatch(ctx context.Context, conn *sql.Conn) (int, error) {
	var b sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT MAX(batch) FROM `+m.table).Scan(&b); err != nil {
		return 0, err
	}
	return int(b.Int64) + 1, nil
}

func (m *Migrator) up(ctx context.Context, conn *sql.Conn, steps int) ([]Result, error) {
	applied, err := m.applied(ctx, conn)
	if err != nil {
		return nil, err
	}
	batch, err := m.nextBatch(ctx, conn)
	if err != nil {
		return nil, err
	}
	pending := m.pending(applied, steps)
	if err := m.check(pending, DirUp); err != nil {
		return nil, err
	}
	var res []Result
	for _, mig := range pending {
		r, ran, err := m.apply(ctx, conn, mig, DirUp, batch)
		if err != nil {
			return res, err
		}
		if ran {
			res = append(res, r)
		}
	}
	return res, nil
}

func (m *Migrator) pending(applied map[int64]record, steps int) []*Migration {
	var out []*Migration
	for _, mig := range m.migrations {
		if steps > 0 && len(out) >= steps {
			break
		}
		if _, ok := applied[mig.Version]; !ok {
			out = append(out, mig)
		}
	}
	return out
}

func (m *Migrator) rollback(ctx context.Context, conn *sql.Conn, steps int, all bool) ([]Result, error) {
	applied, err := m.applied(ctx, conn)
	if err != nil {
		return nil, err
	}
	targets, err := m.rollbackTargets(applied, steps, all)
	if err != nil {
		return nil, err
	}
	if err := m.check(targets, DirDown); err != nil {
		return nil, err
	}
	var res []Result
	for _, mig := range targets {
		r, ran, err := m.apply(ctx, conn, mig, DirDown, 0)
		if err != nil {
			return res, err
		}
		if ran {
			res = append(res, r)
		}
	}
	return res, nil
}

func (m *Migrator) rollbackTargets(applied map[int64]record, steps int, all bool) ([]*Migration, error) {
	type entry struct {
		version int64
		record
	}
	var order []entry
	for v, r := range applied {
		order = append(order, entry{v, r})
	}
	slices.SortFunc(order, func(a, b entry) int {
		if a.batch != b.batch {
			return b.batch - a.batch
		}
		return cmpInt64(b.version, a.version)
	})
	switch {
	case all:
	case steps > 0:
		order = order[:min(steps, len(order))]
	case len(order) > 0:
		last := order[0].batch
		n := 0
		for n < len(order) && order[n].batch == last {
			n++
		}
		order = order[:n]
	}

	var targets []*Migration
	for _, e := range order {
		mig, ok := m.byVersion[e.version]
		if !ok {
			return nil, fmt.Errorf("cannot roll back %d_%s: its file is missing", e.version, e.name)
		}
		if mig.Down == nil {
			return nil, fmt.Errorf("cannot roll back %s: it has no \"-- +migrate Down\" section", mig.Source)
		}
		targets = append(targets, mig)
	}
	return targets, nil
}

// check refuses migs when Lint finds errors in the sections dir runs, and
// logs its warnings.
func (m *Migrator) check(migs []*Migration, dir Direction) error {
	errs, warns := m.lint(migs, dir)
	if m.log != nil {
		for _, w := range warns {
			fmt.Fprintln(m.log, w)
		}
	}
	if len(errs) > 0 {
		return &LintError{Problems: errs}
	}
	return nil
}

// precheck is check without the warnings, for a command that checks again
// right before it runs the sections.
func (m *Migrator) precheck(migs []*Migration, dir Direction) error {
	if errs, _ := m.lint(migs, dir); len(errs) > 0 {
		return &LintError{Problems: errs}
	}
	return nil
}

func (m *Migrator) lint(migs []*Migration, dir Direction) (errs, warns []Problem) {
	for _, mig := range migs {
		sec := &mig.Up
		if dir == DirDown {
			if sec = mig.Down; sec == nil {
				continue
			}
		}
		for _, p := range lintSection(mig, dir, sec, m.d) {
			if p.Severity == SeverityError {
				errs = append(errs, p)
			} else {
				warns = append(warns, p)
			}
		}
	}
	return errs, warns
}

func (m *Migrator) apply(ctx context.Context, conn *sql.Conn, mig *Migration, dir Direction, batch int) (Result, bool, error) {
	sec := &mig.Up
	if dir == DirDown {
		sec = mig.Down
	}
	start := time.Now()
	res := Result{Version: mig.Version, Name: mig.Name, Direction: dir}
	txDDL := m.d.transactionalDDL(ctx, conn)

	if sec.NoTransaction {
		if err := m.execAll(ctx, conn, mig, dir, sec, txDDL); err != nil {
			return res, false, err
		}
		res.Duration = time.Since(start)
		if err := m.record(ctx, conn, mig, dir, batch, res.Duration); err != nil {
			return res, false, err
		}
		m.logResult(res)
		return res, true, nil
	}

	if _, err := conn.ExecContext(ctx, m.d.beginSQL()); err != nil {
		return res, false, fmt.Errorf("begin transaction: %w", err)
	}
	rollback := func() {
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), m.d.rollbackSQL()); err != nil {
			discard(conn)
		}
	}

	var n int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+m.table+` WHERE version = `+m.d.placeholder(1), mig.Version).Scan(&n); err != nil {
		rollback()
		return res, false, err
	}
	if (dir == DirUp) == (n > 0) {
		rollback()
		return res, false, nil
	}
	if err := m.execAll(ctx, conn, mig, dir, sec, txDDL); err != nil {
		rollback()
		return res, false, err
	}
	res.Duration = time.Since(start)
	if err := m.record(ctx, conn, mig, dir, batch, res.Duration); err != nil {
		rollback()
		return res, false, err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		rollback()
		return res, false, fmt.Errorf("commit %s: %w", mig.Source, err)
	}
	m.logResult(res)
	return res, true, nil
}

func (m *Migrator) execAll(ctx context.Context, conn *sql.Conn, mig *Migration, dir Direction, sec *Section, txDDL bool) error {
	fail := func(i int, stmt string, err error) error {
		if cerr := ctx.Err(); cerr != nil && !errors.Is(err, cerr) {
			err = fmt.Errorf("%w (%v)", cerr, err)
		}
		e := &MigrationError{Version: mig.Version, Name: mig.Name, Direction: dir, Err: err}
		if sec.Func == nil {
			e.Statement, e.Total, e.SQL = i+1, len(sec.Statements), stmt
		}
		if sec.Func != nil || i > 0 {
			switch {
			case sec.NoTransaction:
				e.Partial, e.PartialReason = true, "NoTransaction"
			case !txDDL:
				e.Partial, e.PartialReason = true, m.d.Name()+" commits DDL implicitly"
			}
		}
		return e
	}
	if sec.Func != nil {
		if err := callFunc(ctx, conn, sec.Func); err != nil {
			return fail(0, "", err)
		}
		return nil
	}
	for i, stmt := range sec.Statements {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fail(i, stmt, err)
		}
	}
	return nil
}

func (m *Migrator) record(ctx context.Context, conn *sql.Conn, mig *Migration, dir Direction, batch int, d time.Duration) error {
	p := m.d.placeholder
	var err error
	if dir == DirUp {
		_, err = conn.ExecContext(ctx,
			`INSERT INTO `+m.table+` (version, name, batch, checksum, applied_at, duration_ms) VALUES (`+
				p(1)+`, `+p(2)+`, `+p(3)+`, `+p(4)+`, `+p(5)+`, `+p(6)+`)`,
			mig.Version, mig.Name, batch, mig.Checksum, time.Now().UTC(), d.Milliseconds())
	} else {
		_, err = conn.ExecContext(ctx, `DELETE FROM `+m.table+` WHERE version = `+p(1), mig.Version)
	}
	if err != nil {
		return fmt.Errorf("record %s %s: %w", dir, mig.Source, err)
	}
	return nil
}

func (m *Migrator) logResult(r Result) {
	if m.log == nil {
		return
	}
	arrow := "↑"
	if r.Direction == DirDown {
		arrow = "↓"
	}
	took := "<1ms"
	if r.Duration >= time.Millisecond {
		took = r.Duration.Round(time.Millisecond).String()
	}
	fmt.Fprintf(m.log, "%s %d_%s (%s)\n", arrow, r.Version, r.Name, took)
}

func snippet(s string) string {
	const limit = 300
	if len(s) > limit {
		return s[:limit] + "…"
	}
	return s
}

func callFunc(ctx context.Context, conn *sql.Conn, f Func) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return f(ctx, conn)
}
