// Package datasync copies tables from one database to another: SQLite,
// PostgreSQL, MySQL, MariaDB and SQL Server, in any direction.
//
// Copy creates each missing table on the target, translating column types
// between engines, then copies the rows in primary-key order, a page at a
// time. Every page is written together with a checkpoint row in the target's
// migrate_sync table, in one transaction, so a copy that is interrupted —
// killed, cancelled, a lost connection — continues from the last committed
// page when Copy runs again with the same Job. Rows are written as upserts,
// so copying a page twice changes nothing.
//
// Every copied table needs a primary key. Indexes other than the primary
// key, foreign keys, defaults and checks are not copied.
//
// Options.TargetURL copies into Elasticsearch, OpenSearch or MongoDB
// instead: an index or collection per table, a document per row. These
// have no transactions, so each page is written before its checkpoint and
// a rerun writes it again.
//
//	err := datasync.Copy(ctx, datasync.Options{
//		Source: src, SourceDialect: migrate.MySQL,
//		Target: dst, TargetDialect: migrate.Postgres,
//	})
package datasync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/linzeyan/migrate"
)

// StateTable is the table on the target that records how far each job got.
const StateTable = "migrate_sync"

// DefaultJob names the checkpoint when Options.Job is empty.
const DefaultJob = "default"

// DefaultBatch is the page size when Options.Batch is zero.
const DefaultBatch = 1000

// Options configures Copy.
type Options struct {
	Source        *sql.DB
	SourceDialect migrate.Dialect
	Target        *sql.DB
	TargetDialect migrate.Dialect
	// TargetURL, when set, names a document store to copy into instead of
	// Target: elasticsearch://, opensearch://, mongodb:// or mongodb+srv://
	// (see IsDocumentURL). Changes only flow from the source to it.
	TargetURL string
	// Tables to copy, by name or by a pattern such as "order_*" (see
	// path.Match); every table of the source's current schema, or of
	// Schemas, when empty, except migrate's own history and lock tables and
	// StateTable. The current schema is the one the source's URL picks:
	// search_path on PostgreSQL, the database on MySQL, the user's default
	// schema on SQL Server.
	Tables []string
	// Schemas copies the tables of these schemas of the source in one job,
	// instead of those of its current schema: PostgreSQL and SQL Server
	// schemas, MySQL and MariaDB databases; a SQLite source has none. Each
	// table goes to the schema or database of the same name on a
	// PostgreSQL, MySQL, MariaDB or SQL Server target, which must exist,
	// and on SQLite, Elasticsearch, OpenSearch and MongoDB to a table,
	// index or collection named schema_table.
	//
	// Tables and Exclude then match "schema.table" as well as the table's
	// name. The other rules are keyed by "schema.table" (or
	// "schema.table.column") for one schema's table, or by "table" (or
	// "table.column") for the table of that name in every schema; a key
	// with a schema wins over one without for its table. A key's first
	// part is read as a schema when it is one of Schemas and its second
	// part is a table of it. Progress, Verify and Status name each table
	// "schema.table".
	//
	// Sync follows every schema with one change stream: one PostgreSQL
	// replication slot, one binary log reader, a SQL Server capture
	// instance per table.
	//
	//	datasync.Sync(ctx, datasync.Options{
	//		Source: src, SourceDialect: migrate.Postgres, SourceURL: srcURL,
	//		Target: dst, TargetDialect: migrate.Postgres,
	//		Schemas: []string{"sales", "hr"},
	//		Where:   map[string]string{"sales.orders": "status <> 'draft'"},
	//	})
	Schemas []string
	// Exclude leaves out the tables these names or patterns match.
	Exclude []string
	// Job names the checkpoint, so one target can receive several copies;
	// DefaultJob when empty.
	Job string
	// Batch is how many rows a page holds; DefaultBatch when zero. A page
	// is also capped by the target's limit on bind parameters.
	Batch int
	// Names chooses the target's table and column names; NamesKeep, the
	// default, uses the source's names and case exactly.
	Names Names
	// Types gives columns a target type of your choosing, written in the
	// target's SQL and keyed by source "table.column": {"users.age":
	// "bigint"}. Before anything is copied, a conversion that can never
	// work is refused, and one that could lose data (narrowing, text to
	// number, timestamp to date) has every source value checked; the copy
	// stops listing the values that would change.
	Types map[string]string
	// Rename gives tables and columns target names of your choosing, keyed
	// by source "table" or "table.column": {"users": "app_users",
	// "users.fname": "first_name"}. It wins over Names.
	Rename map[string]string
	// Prefix goes before the target name of every table, to keep apart the
	// tables of several schemas copied into one database: "sales_".
	Prefix string
	// Columns copies only some columns of a table, keyed by source table;
	// the columns of its primary key must be among them.
	Columns map[string][]string
	// Where copies only the rows of a table that match a condition, keyed
	// by source table and written in the source's SQL: {"orders":
	// "status <> 'draft'"}. While following changes, a row that stops
	// matching is deleted from the target.
	Where map[string]string
	// Add gives tables more columns, keyed by "table.column" with the new
	// column's target name; the source computes each for every row it
	// reads.
	Add map[string]Computed
	// TargetWhere lets a source row overwrite or delete the target's row
	// only when the target's row matches a condition, keyed by source table
	// and written in the target's SQL over the target's columns: {"orders":
	// "locked = 0"}. Rows the target does not have yet are always written.
	// SQL targets only.
	TargetWhere map[string]string
	// TargetAdd gives target columns a value the target computes each time
	// a row is written, keyed by "table.column" with the column's target
	// name; Expr is in the target's SQL and may use the row's columns as
	// just written, such as now() or CASE WHEN status = 'locked' THEN 1
	// END. Type, in the target's SQL, is needed when sync creates the
	// table. SQL targets only.
	TargetAdd map[string]Computed
	// OnDelete says what a row deleted on the source does on the target,
	// keyed by source table: "keep" leaves it, and assignments in the
	// target's SQL, such as "deleted_at = now()", mark it instead. The
	// default deletes it. A TRUNCATE on the source does the same to every
	// row. Only "keep" works on Elasticsearch, OpenSearch and MongoDB.
	OnDelete map[string]string
	// Indexes copies the source tables' secondary indexes and unique
	// constraints on plain columns to the tables of a SQL target, and to
	// MongoDB collections. A target table that exists gets those it has no
	// index on the same columns for. Indexes are created after the copy,
	// before following changes. An index that cannot be copied is
	// reported in Progress.Note. A unique index is copied as a plain one on
	// a table with TargetWhere or OnDelete, which can leave rows the source
	// no longer has.
	Indexes bool
	// Progress, when set, is called after every committed page, once for
	// each table that was already complete, and, in Sync, for every table
	// a committed batch of changes touched.
	Progress func(Progress)
	// SourceURL is the source's URL, needed by Sync to read the change log
	// of MySQL, MariaDB and PostgreSQL over a replication connection.
	SourceURL string
	// check makes run stop once everything is checked, before it writes.
	check bool
	// Once makes Sync return once it has applied every change the source
	// committed before the copy finished, instead of following changes
	// until ctx is cancelled.
	Once bool
}

// Computed is a column Options.Add adds: Expr is an expression in the
// source's SQL over the table's columns, such as 'eu' or price * qty, and
// Type its type in the source's SQL, such as varchar(10) or numeric(12,2).
type Computed struct {
	Type string
	Expr string
}

// Progress reports one table's state.
type Progress struct {
	Table string
	// Rows copied so far for this table, including earlier runs.
	Rows int64
	// Done is set when the table is complete.
	Done bool
	// Skipped is set, with Done, for a table an earlier run completed.
	Skipped bool
	// Changes is how many changed rows of the table a batch of changes
	// applied; set only by Sync after the copy.
	Changes int
	// Emptied is set when the batch emptied the table, as the source's
	// TRUNCATE did.
	Emptied bool
	// Added names the columns the table gained on the source while Sync
	// followed it; Sync adds them to the target and copies the table again.
	Added []string
	// Note is something to know about the table, such as an index that
	// was not copied.
	Note string
}

var stateTable = &table{name: StateTable}

func init() {
	cols := []*column{
		{name: "job", kind: kindString, size: 100},
		{name: "tbl", kind: kindString, size: 200},
		{name: "done", kind: kindBool},
		{name: "last_key", kind: kindString, nullable: true},
		{name: "row_count", kind: kindInt64},
		{name: "updated_at", kind: kindTimestampTZ},
	}
	stateTable.cols = cols
	stateTable.key = cols[:2]
}

type state struct {
	done    bool
	lastKey []any
	rows    int64
	// pos is the change log position of the changesRow.
	pos     string
	updated time.Time
}

// changesRow is the StateTable row that records how far a job has
// applied the source's changes.
const changesRow = "@changes"

func inTx(ctx context.Context, dst *endpoint, fn func(*sql.Tx) error) error {
	tx, err := dst.conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func family(d migrate.Dialect) (string, error) {
	if d == nil {
		return "", errors.New("no dialect")
	}
	switch d.Name() {
	case "postgres", "mysql", "sqlserver", "sqlite":
		return d.Family(), nil
	}
	return "", fmt.Errorf("sync does not support %s", d.Name())
}

type endpoint struct {
	conn   *sql.Conn
	family string
	// cockroach is set for CockroachDB, which has no temporary tables by
	// default.
	cockroach bool
}

func open(ctx context.Context, db *sql.DB, d migrate.Dialect) (*endpoint, error) {
	f, err := family(d)
	if err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if f == "mysql" {
		if _, err := conn.ExecContext(ctx, `SET time_zone = '+00:00'`); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return &endpoint{conn: conn, family: f, cockroach: d.Name() == "cockroachdb"}, nil
}

// Check runs every check Copy runs before it writes — the tables, the
// rules, the target's names and types, the columns of the target tables
// that exist, and every source value a conversion could change — and
// writes nothing.
func Check(ctx context.Context, opts Options) error {
	opts.check = true
	return runOnce(ctx, opts, false)
}

// CheckSync runs Check's checks, and those Sync runs before it follows the
// source's changes: the change log's settings, the user's privileges, and
// for a job that ran, that its slot, capture or triggers are still there.
func CheckSync(ctx context.Context, opts Options) error {
	opts.check = true
	return runOnce(ctx, opts, true)
}

// Copy copies the source's tables to the target, continuing an earlier,
// interrupted copy of the same job. A table that is already complete for
// the job is not copied again; Drop forgets a job.
func Copy(ctx context.Context, opts Options) error {
	return run(ctx, opts, false)
}

func run(ctx context.Context, opts Options, following bool) error {
	for {
		err := runOnce(ctx, opts, following)
		var grew *schemaChange
		if !following || !errors.As(err, &grew) {
			return err
		}
		if opts.Progress != nil {
			opts.Progress(Progress{Table: grew.table, Added: grew.added})
		}
	}
}

func runOnce(ctx context.Context, opts Options, following bool) error {
	if opts.Job == "" {
		opts.Job = DefaultJob
	}
	if opts.Batch <= 0 {
		opts.Batch = DefaultBatch
	}
	src, err := open(ctx, opts.Source, opts.SourceDialect)
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	defer src.conn.Close()
	dst, err := openStore(ctx, opts)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	defer func() { _ = dst.close() }()

	cross := src.family != dst.family()
	tables, err := verifiedTables(ctx, src, cross, opts)
	if err != nil {
		return err
	}
	if opts.Indexes {
		if err := inspectIndexes(ctx, src.conn, src.family, tables); err != nil {
			return fmt.Errorf("source: %w", err)
		}
		for _, t := range tables {
			resolveIndexes(t)
		}
	}
	if err := dst.prepare(ctx, src, opts, tables); err != nil {
		return err
	}
	states, err := dst.states(ctx)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if opts.check {
		for _, t := range tables {
			_, t.grow = states[t.id()]
		}
		if err := dst.createTables(ctx, tables); err != nil || !following {
			return err
		}
		return checkFollow(ctx, src, opts, tables, cross, states)
	}
	var f feed
	changes, started := states[changesRow]
	if following {
		if !started && len(states) > 0 {
			return notFollowed(opts.Job)
		}
		reset := func(t *table) error { return dst.reset(ctx, t.id()) }
		if f, err = newFeed(ctx, src, opts, tables, changes.pos, cross, states, reset); err != nil {
			return fmt.Errorf("source: %w", err)
		}
		defer func() { _ = f.close() }()
		if !started {
			if changes.pos, err = f.start(ctx); err != nil {
				return fmt.Errorf("source: %w", err)
			}
			if err := dst.writeChanges(ctx, nil, changes.pos, 0); err != nil {
				return err
			}
		}
	}
	for _, t := range tables {
		_, t.grow = states[t.id()]
	}
	if err := dst.createTables(ctx, tables); err != nil {
		return err
	}
	noted := make([]int, len(tables))
	note := func() {
		for i, t := range tables {
			if opts.Progress != nil {
				for _, n := range t.notes[noted[i]:] {
					opts.Progress(Progress{Table: t.id(), Note: n})
				}
			}
			noted[i] = len(t.notes)
		}
	}
	for _, t := range tables {
		if t.recopy {
			states[t.id()] = state{}
		}
	}
	note()
	if err := copyTables(ctx, src, dst, tables, opts, states); err != nil {
		return err
	}
	if err := dst.addIndexes(ctx, tables); err != nil {
		return err
	}
	note()
	if f == nil {
		return nil
	}
	return follow(ctx, src, dst, f, opts, changes)
}

// copyTables copies the tables not done yet. The tables of each schema of
// Options.Schemas are copied at the same time as the other schemas', each
// over its own connections, when the target can take that.
func copyTables(ctx context.Context, src *endpoint, dst store, tables []*table, opts Options, states map[string]state) error {
	copyAll := func(ctx context.Context, src *endpoint, dst store, tables []*table) error {
		for _, t := range tables {
			st := states[t.id()]
			if st.done {
				if opts.Progress != nil {
					opts.Progress(Progress{Table: t.id(), Rows: st.rows, Done: true, Skipped: true})
				}
				continue
			}
			if err := copyTable(ctx, src, dst, t, opts, st); err != nil {
				return fmt.Errorf("copy %s: %w", t.id(), err)
			}
		}
		return nil
	}
	var groups [][]*table
	for _, t := range tables {
		if i := slices.IndexFunc(groups, func(g []*table) bool { return g[0].schema == t.schema }); i >= 0 {
			groups[i] = append(groups[i], t)
		} else {
			groups = append(groups, []*table{t})
		}
	}
	if len(groups) < 2 {
		return copyAll(ctx, src, dst, tables)
	}
	if probe, err := dst.fork(ctx); err != nil || probe == nil {
		if err != nil {
			return fmt.Errorf("target: %w", err)
		}
		return copyAll(ctx, src, dst, tables)
	} else if err := probe.close(); err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if opts.Progress != nil {
		var mu sync.Mutex
		progress := opts.Progress
		opts.Progress = func(p Progress) {
			mu.Lock()
			defer mu.Unlock()
			progress(p)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make([]error, len(groups))
	var wg sync.WaitGroup
	for i, g := range groups {
		wg.Go(func() {
			defer func() {
				if errs[i] != nil {
					cancel()
				}
			}()
			if i == 0 {
				errs[i] = copyAll(ctx, src, dst, g)
				return
			}
			s, err := open(ctx, opts.Source, opts.SourceDialect)
			if err != nil {
				errs[i] = fmt.Errorf("source: %w", err)
				return
			}
			defer s.conn.Close()
			d, err := dst.fork(ctx)
			if err != nil {
				errs[i] = fmt.Errorf("target: %w", err)
				return
			}
			defer func() { _ = d.close() }()
			errs[i] = copyAll(ctx, s, d, g)
		})
	}
	wg.Wait()
	if failed := slices.DeleteFunc(slices.Clone(errs), func(err error) bool { return err == nil || errors.Is(err, context.Canceled) }); len(failed) > 0 {
		return errors.Join(failed...)
	}
	return errors.Join(errs...)
}

func selectTables(all []*table, names, exclude []string, srcFamily string) ([]*table, error) {
	skip := []string{migrate.DefaultTable, migrate.DefaultTable + "_lock", StateTable, MarkerTable}
	own := func(t *table) bool { return slices.Contains(skip, t.name) || strings.HasPrefix(t.name, StateTable+"_") }
	match := func(n string, t *table) bool {
		ok, _ := path.Match(n, t.name)
		if !ok && t.schema != "" {
			ok, _ = path.Match(n, t.id())
		}
		return ok
	}
	var out []*table
	if len(names) == 0 {
		for _, t := range all {
			if !own(t) {
				out = append(out, t)
			}
		}
	}
	var problems []string
	for _, n := range names {
		if _, err := path.Match(n, ""); err != nil {
			problems = append(problems, fmt.Sprintf("--tables %q: %v", n, err))
			continue
		}
		found := false
		for _, t := range all {
			if match(n, t) && (n == t.name || n == t.id() || !own(t)) {
				found = true
				if !slices.Contains(out, t) {
					out = append(out, t)
				}
			}
		}
		if !found {
			problems = append(problems, fmt.Sprintf("source has no table %q", n))
		}
	}
	for _, n := range exclude {
		if _, err := path.Match(n, ""); err != nil {
			problems = append(problems, fmt.Sprintf("--exclude %q: %v", n, err))
			continue
		}
		before := len(out)
		out = slices.DeleteFunc(out, func(t *table) bool { return match(n, t) })
		if len(out) == before {
			problems = append(problems, fmt.Sprintf("--exclude %q matches none of the tables being copied", n))
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	for _, t := range out {
		if len(t.key) == 0 {
			problems = append(problems, t.id()+": no primary key")
		}
		for _, c := range t.cols {
			if c.err != nil {
				problems = append(problems, fmt.Sprintf("%s.%s: %v", t.id(), c.name, c.err))
			}
		}
		for _, k := range t.key {
			if srcFamily == "sqlite" && (k.kind == kindDate || k.kind == kindTime || k.kind == kindTimestamp || k.kind == kindTimestampTZ) {
				problems = append(problems, fmt.Sprintf("%s.%s: a %s primary key in SQLite is not supported", t.id(), k.name, k.kind))
			}
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	return out, nil
}

// ruleTables resolves the key of a rule: the tables it names and the
// column after them, if any. The key starts with a schema when its first
// part is the schema of one of tables and its second part that table's
// name; qualified says so. Otherwise its first part is a table name, and
// the key names the table of that name in every schema.
func ruleTables(tables []*table, spec string) (named []*table, col string, qualified bool) {
	if s, rest, ok := strings.Cut(spec, "."); ok {
		tn, cn, _ := strings.Cut(rest, ".")
		for _, t := range tables {
			if t.schema != "" && t.schema == s && t.name == tn {
				return []*table{t}, cn, true
			}
		}
	}
	tn, cn, _ := strings.Cut(spec, ".")
	for _, t := range tables {
		if t.name == tn {
			named = append(named, t)
		}
	}
	return named, cn, false
}

// ruleKeys orders the keys of a rule: those without a schema first, so
// that a key with one wins for its table.
func ruleKeys[V any](tables []*table, rules map[string]V) []string {
	keys := slices.Sorted(maps.Keys(rules))
	slices.SortStableFunc(keys, func(a, b string) int {
		_, _, qa := ruleTables(tables, a)
		_, _, qb := ruleTables(tables, b)
		switch {
		case qa == qb:
			return 0
		case qb:
			return -1
		}
		return 1
	})
	return keys
}

// applyRules applies Options.Columns, Where and Add to tables, checks that
// Rename names only them, and runs each changed table's query once on the
// source, so a mistake stops the copy before anything is written.
func applyRules(ctx context.Context, src *endpoint, tables []*table, opts Options) error {
	var problems []string
	find := func(what, spec string) ([]*table, string) {
		named, cn, _ := ruleTables(tables, spec)
		if len(named) == 0 {
			problems = append(problems, fmt.Sprintf("%s %s: no such table among the tables being copied", what, spec))
		}
		return named, cn
	}
	for _, tn := range ruleKeys(tables, opts.Columns) {
		cols := opts.Columns[tn]
		named, _ := find("--columns", tn)
		for _, t := range named {
			var keep []*column
			for _, c := range t.cols {
				if slices.Contains(cols, c.name) {
					keep = append(keep, c)
				}
			}
			for _, n := range cols {
				if t.col(n) == nil {
					problems = append(problems, fmt.Sprintf("--columns %s: %s has no column %s", tn, t.id(), n))
				}
			}
			for _, k := range t.key {
				if !slices.Contains(keep, k) {
					problems = append(problems, fmt.Sprintf("--columns %s: the primary key column %s must be copied", tn, k.name))
				}
			}
			t.source, t.cols = t.sourceCols(), keep
		}
	}
	for _, tn := range ruleKeys(tables, opts.Where) {
		named, _ := find("--where", tn)
		for _, t := range named {
			t.where = opts.Where[tn]
		}
	}
	for _, spec := range ruleKeys(tables, opts.Add) {
		add := opts.Add[spec]
		named, cn := find("--add", spec)
		if len(named) == 0 {
			continue
		}
		if cn == "" || add.Expr == "" || add.Type == "" {
			problems = append(problems, fmt.Sprintf("--add %s: needs table.column, a type and an expression", spec))
			continue
		}
		for _, t := range named {
			if t.col(cn) != nil {
				problems = append(problems, fmt.Sprintf("--add %s: %s already has a column %s", spec, t.id(), cn))
				continue
			}
			c, err := targetColumn(src.family, add.Type)
			if err != nil {
				problems = append(problems, fmt.Sprintf("--add %s: %v", spec, err))
				continue
			}
			c.name, c.to, c.expr, c.added, c.nullable = cn, cn, "("+add.Expr+")", true, true
			t.source, t.cols = t.sourceCols(), append(slices.Clone(t.cols), c)
		}
	}
	for _, tn := range ruleKeys(tables, opts.TargetWhere) {
		named, _ := find("--target-where", tn)
		for _, t := range named {
			t.targetWhere = opts.TargetWhere[tn]
		}
	}
	for _, tn := range ruleKeys(tables, opts.OnDelete) {
		named, _ := find("--on-delete", tn)
		for _, t := range named {
			t.onDelete = strings.TrimSpace(opts.OnDelete[tn])
			if t.onDelete == "" || t.onDelete == "delete" {
				t.onDelete = ""
			}
		}
	}
	for _, spec := range ruleKeys(tables, opts.TargetAdd) {
		add := opts.TargetAdd[spec]
		named, cn := find("--target-add", spec)
		if len(named) == 0 {
			continue
		}
		if cn == "" || add.Expr == "" {
			problems = append(problems, fmt.Sprintf("--target-add %s: needs table.column and an expression", spec))
			continue
		}
		for _, t := range named {
			t.targetAdd = append(t.targetAdd, targetExpr{name: cn, typ: add.Type, expr: add.Expr})
		}
	}
	for spec := range opts.Rename {
		named, cn := find("--rename", spec)
		for _, t := range named {
			if cn != "" && slices.IndexFunc(t.cols, func(c *column) bool { return c.name == cn && !c.added }) < 0 {
				problems = append(problems, fmt.Sprintf("--rename %s: %s has no column %s among the ones copied", spec, t.id(), cn))
			}
		}
	}
	if len(problems) == 0 {
		for _, t := range tables {
			if t.source == nil && t.where == "" {
				continue
			}
			q := "SELECT " + selectList(src.family, t) + " FROM " + srcRef(src.family, t) + " WHERE 1 = 0"
			if t.where != "" {
				q += " AND (" + t.where + ")"
			}
			rows, err := src.conn.QueryContext(ctx, q)
			if err == nil {
				err = closeRows(rows)
			}
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: the source cannot run its --where or --add: %v", t.id(), err))
			}
		}
	}
	if len(problems) > 0 {
		slices.Sort(problems)
		return fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	return nil
}

func tableExists(ctx context.Context, e *endpoint, name string) (bool, error) {
	var q string
	switch e.family {
	case "postgres":
		q = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1`
	case "mysql":
		q = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`
	case "sqlserver":
		q = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = SCHEMA_NAME() AND table_name = @p1`
	default:
		q = `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`
	}
	var n int
	err := e.conn.QueryRowContext(ctx, q, name).Scan(&n)
	return n > 0, err
}

// ensureTable creates t on the target unless a table of that name exists,
// in which case it must have every column t has. existing is the target's
// tables; nil means look the name up. fold is how the target compares names.
//
// When t.grow is set, the columns of t the target table lacks are added,
// after reset makes the table's checkpoint say nothing is copied, and
// t.recopy is set.
func ensureTable(ctx context.Context, dst *endpoint, srcFamily string, t *table, existing []*table, fold folding, reset func() error) error {
	if existing == nil {
		ok, err := tableExists(ctx, dst, t.out())
		if err != nil || ok {
			return err
		}
	} else if name, missing, ok := missingColumns(t, existing, fold); ok {
		if len(missing) > 0 && t.grow {
			if err := reset(); err != nil {
				return err
			}
			t.recopy = true
			return addColumns(ctx, dst, srcFamily, t, name, missing)
		}
		if len(missing) > 0 {
			return fmt.Errorf("target table %s has no column %s; add it or drop the table", name, strings.Join(missing, ", "))
		}
		return nil
	}
	ddl, err := createTable(dst.family, srcFamily, t)
	if err != nil {
		return err
	}
	if _, err := dst.conn.ExecContext(ctx, ddl); err != nil {
		if t == stateTable {
			if ok, _ := tableExists(ctx, dst, t.name); ok {
				return nil
			}
		}
		return fmt.Errorf("create %s on the target: %w\n%s", t.out(), err, ddl)
	}
	t.created = true
	return nil
}

// missingColumns finds t among the target's tables: its name there, and the
// columns of t, with those of TargetAdd, it lacks.
func missingColumns(t *table, existing []*table, fold folding) (name string, missing []string, ok bool) {
	i := slices.IndexFunc(existing, func(e *table) bool { return fold.target(e, t) })
	if i < 0 {
		return "", nil, false
	}
	names := make([]string, 0, len(t.cols)+len(t.targetAdd))
	for _, c := range t.cols {
		names = append(names, c.out())
	}
	for _, x := range t.targetAdd {
		names = append(names, x.name)
	}
	for _, n := range names {
		if !slices.ContainsFunc(existing[i].cols, func(e *column) bool { return fold.columns(e.name) == fold.columns(n) }) {
			missing = append(missing, n)
		}
	}
	return existing[i].name, missing, true
}

// resolveIndexes names the target columns of t's indexes, or says why an
// index cannot be copied.
func resolveIndexes(t *table) {
	for i := range t.indexes {
		ix := &t.indexes[i]
		for _, n := range ix.cols {
			c := t.col(n)
			if ix.problem == "" && (c == nil || c.added) {
				ix.problem = "its column " + n + " is not copied"
			}
			if c != nil {
				ix.to = append(ix.to, c.out())
			}
		}
		if ix.problem == "" && ix.unique && (t.targetWhere != "" || t.onDelete != "") {
			ix.unique = false
			t.notes = append(t.notes, fmt.Sprintf("unique index %s is copied as a plain index: --target-where and --on-delete can leave rows the source no longer has", ix.name))
		}
		if ix.problem != "" {
			t.notes = append(t.notes, fmt.Sprintf("index %s is not copied: %s", ix.name, ix.problem))
		}
	}
}

// createIndexes creates on the target the indexes of t that can be copied
// and that have, the target table's indexes, does not hold already, noting
// the ones the target refuses.
func createIndexes(ctx context.Context, dst *endpoint, srcFamily string, t *table, have []index, fold folding) {
	for _, ix := range t.indexes {
		if ix.problem != "" {
			continue
		}
		same := func(h index) bool {
			return slices.EqualFunc(h.cols, ix.to, func(a, b string) bool { return fold.columns(a) == fold.columns(b) })
		}
		if slices.ContainsFunc(have, same) {
			continue
		}
		if slices.ContainsFunc(have, func(h index) bool { return strings.EqualFold(h.name, ix.name) }) {
			t.notes = append(t.notes, fmt.Sprintf("index %s is not copied: the target table has an index of that name on other columns", ix.name))
			continue
		}
		cols := make([]string, len(ix.to))
		for i, n := range ix.to {
			cols[i] = quoteIdent(dst.family, n)
		}
		q := "CREATE INDEX "
		if ix.unique {
			q = "CREATE UNIQUE INDEX "
		}
		q += quoteIdent(dst.family, ix.name) + " ON " + dstRef(dst.family, t) + " (" + strings.Join(cols, ", ") + ")"
		if ix.unique && dst.family == "sqlserver" && srcFamily != "sqlserver" {
			// SQL Server lets a unique index hold one NULL; elsewhere it
			// holds any number.
			var notNull []string
			for _, n := range ix.cols {
				if c := t.col(n); c.nullable {
					notNull = append(notNull, quoteIdent(dst.family, c.out())+" IS NOT NULL")
				}
			}
			if len(notNull) > 0 {
				q += " WHERE " + strings.Join(notNull, " AND ")
			}
		}
		if _, err := dst.conn.ExecContext(ctx, q); err != nil {
			t.notes = append(t.notes, fmt.Sprintf("index %s is not copied: the target refused it: %v", ix.name, err))
		}
	}
}

// addable is the type addColumns gives column n of t, the target's table
// name.
func addable(family, srcFamily string, t *table, name, n string) (string, error) {
	if i := slices.IndexFunc(t.cols, func(c *column) bool { return c.out() == n }); i >= 0 {
		return columnType(family, srcFamily, t.cols[i], keyBudget(family, t, t.cols[i]))
	}
	if j := slices.IndexFunc(t.targetAdd, func(x targetExpr) bool { return x.name == n }); j >= 0 && t.targetAdd[j].typ != "" {
		return t.targetAdd[j].typ, nil
	}
	return "", fmt.Errorf("target table %s has no column %s; add it or drop the table", name, n)
}

// addColumns adds to the target table the columns of t named missing, which
// the job's earlier runs did not copy: columns the source table gained.
func addColumns(ctx context.Context, dst *endpoint, srcFamily string, t *table, name string, missing []string) error {
	add := "ADD COLUMN "
	if dst.family == "sqlserver" {
		add = "ADD "
	}
	for _, n := range missing {
		typ, err := addable(dst.family, srcFamily, t, name, n)
		if err != nil {
			return err
		}
		q := "ALTER TABLE " + tableRef(dst.family, t.dstSchema, name) + " " + add + quoteIdent(dst.family, n) + " " + typ
		if _, err := dst.conn.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("add %s to %s on the target: %w", n, name, err)
		}
	}
	return nil
}

func loadStates(ctx context.Context, dst *endpoint, job string) (map[string]state, error) {
	rows, err := dst.conn.QueryContext(ctx, `SELECT tbl, done, last_key, row_count, updated_at FROM `+
		quoteIdent(dst.family, StateTable)+` WHERE job = `+placeholder(dst.family, 1), job)
	if err != nil {
		return nil, err
	}
	out := map[string]state{}
	for rows.Next() {
		var tbl string
		var done, updated any
		var key sql.NullString
		var st state
		if err := rows.Scan(&tbl, &done, &key, &st.rows, &updated); err != nil {
			rows.Close()
			return nil, err
		}
		b, err := toBool(done)
		if err != nil {
			rows.Close()
			return nil, err
		}
		st.done = b.(bool)
		at, err := normalize(kindTimestampTZ, updated)
		if err != nil {
			rows.Close()
			return nil, err
		}
		st.updated = at.(time.Time)
		if tbl == changesRow {
			st.pos = key.String
		} else if key.Valid {
			if st.lastKey, err = decodeKey(key.String); err != nil {
				rows.Close()
				return nil, err
			}
		}
		out[tbl] = st
	}
	return out, closeRows(rows)
}

func columnTypes(dst, src string, t *table) ([]string, error) {
	types := make([]string, len(t.cols))
	for i, c := range t.cols {
		var err error
		if types[i], err = columnType(dst, src, c, keyBudget(dst, t, c)); err != nil {
			return nil, err
		}
	}
	return types, nil
}

// targetSpecs returns, for each column of t, the target column it is
// written to as the target reports it, or nil where that is unknown.
func targetSpecs(t *table, target []*table, fold folding) []*column {
	specs := make([]*column, len(t.cols))
	i := slices.IndexFunc(target, func(e *table) bool { return fold.target(e, t) })
	if i < 0 {
		return specs
	}
	for j, c := range t.cols {
		k := slices.IndexFunc(target[i].cols, func(e *column) bool { return fold.columns(e.name) == fold.columns(c.out()) })
		if k >= 0 && target[i].cols[k].err == nil {
			specs[j] = target[i].cols[k]
		}
	}
	return specs
}

func copyTable(ctx context.Context, src *endpoint, dst store, t *table, opts Options, st state) error {
	keyIdx := make([]int, len(t.key))
	for i, k := range t.key {
		keyIdx[i] = slices.Index(t.cols, k)
	}
	limit := dst.pageSize(t)
	firstStmt, err := src.conn.PrepareContext(ctx, pageQuery(src.family, t, true, limit))
	if err != nil {
		return err
	}
	defer func() { _ = firstStmt.Close() }()
	nextStmt, err := src.conn.PrepareContext(ctx, pageQuery(src.family, t, false, limit))
	if err != nil {
		return err
	}
	defer func() { _ = nextStmt.Close() }()

	readCtx, stop := context.WithCancel(ctx)
	pages := make(chan sourcePage)
	defer func() {
		stop()
		for range pages {
		}
	}()
	go func() {
		defer close(pages)
		after := st.lastKey
		for {
			var rows *sql.Rows
			var err error
			if after == nil {
				rows, err = firstStmt.QueryContext(readCtx)
			} else {
				args := make([]any, len(after))
				for i, v := range after {
					args[i] = keyArg(src.family, t.key[i].kind, t.key[i].native, v)
				}
				rows, err = nextStmt.QueryContext(readCtx, keyArgs(args)...)
			}
			p := sourcePage{err: err}
			if err == nil {
				p.rows, p.last, p.err = readPage(rows, t, keyIdx)
			}
			select {
			case pages <- p:
			case <-readCtx.Done():
				return
			}
			if p.err != nil || len(p.rows)/len(t.cols) < limit {
				return
			}
			after = p.last
		}
	}()

	for p := range pages {
		if p.err != nil {
			return p.err
		}
		n := len(p.rows) / len(t.cols)
		next := state{done: n < limit, lastKey: st.lastKey, rows: st.rows + int64(n)}
		if n > 0 {
			next.lastKey = p.last
		}
		if err := dst.writePage(ctx, t, p.rows, next); err != nil {
			return err
		}
		st = next
		if opts.Progress != nil {
			opts.Progress(Progress{Table: t.id(), Rows: st.rows, Done: st.done})
		}
		if st.done {
			return nil
		}
	}
	return ctx.Err()
}

// sourcePage is a page copyTable's reader read: canonical rows and the raw
// key of the last one.
type sourcePage struct {
	rows, last []any
	err        error
}

func saveState(ctx context.Context, tx *sql.Tx, dst *endpoint, job, tbl string, done bool, key any, rows int64) error {
	types, err := columnTypes(dst.family, "", stateTable)
	if err != nil {
		return err
	}
	args := []any{job, tbl, done, key, rows, time.Now().UTC()}
	for i, v := range args {
		if args[i], err = bind(dst.family, stateTable.cols[i].kind, v); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, upsertSQL(dst.family, stateTable, 1, types), args...)
	return err
}

// writer writes canonical rows of one table to the target.
type writer struct {
	dst   *endpoint
	t     *table
	types []string
	specs []*column
	limit int
	full  string
	// msMerge is the MERGE msBulkUpsert runs, built on first use.
	msMerge string
	// pgMerge is the INSERT pgBulkUpsert runs, built on first use.
	pgMerge string
}

func newWriter(dst *endpoint, srcFamily string, t *table, specs []*column, batch int) (*writer, error) {
	types, err := columnTypes(dst.family, srcFamily, t)
	if err != nil {
		return nil, err
	}
	for i, spec := range specs {
		if spec != nil && spec.codePage != 0 && !t.isKey(t.cols[i]) {
			types[i] = "nvarchar(max)"
		}
	}
	w := &writer{dst: dst, t: t, types: types, specs: specs, limit: min(batch, maxParams(dst.family)/len(t.cols))}
	w.full = upsertSQL(dst.family, t, w.limit, types)
	return w, nil
}

// value turns the canonical value v of column i into what the target's
// driver is given.
func (w *writer) value(i int, v any) (any, error) {
	c := w.t.cols[i]
	k := c.kind
	var err error
	if c.dst != nil {
		if v, err = convert(w.dst.family, c.kind, v, c.dst); err != nil {
			return nil, fmt.Errorf("%s: %w", c.name, err)
		}
		k = c.dst.kind
	}
	if spec := w.specs[i]; spec != nil && v != nil && spec.kind == k {
		if err := fits(w.dst.family, spec, v); err != nil {
			return nil, fmt.Errorf("%s: %w", c.name, err)
		}
	}
	b, err := bind(w.dst.family, k, v)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", c.name, err)
	}
	return b, nil
}

// upsert writes page, canonical values row after row, in tx on conn.
// fresh says the target holds none of them yet, so Options.TargetWhere has
// no row to test.
func (w *writer) upsert(ctx context.Context, conn *sql.Conn, tx *sql.Tx, page []any, fresh bool) error {
	per := len(w.t.cols)
	for len(page) > 0 {
		n := min(len(page)/per, w.limit)
		args := make([]any, n*per)
		for i := range args {
			var err error
			if args[i], err = w.value(i%per, page[i]); err != nil {
				return err
			}
		}
		idx := keyIndexes(w.t)
		keys := make([][]any, n)
		for r := range n {
			keys[r] = rowKey(idx, page, r*per)
		}
		var frozen map[string]bool
		if w.t.targetWhere != "" && len(w.t.targetAdd) > 0 && !fresh {
			var err error
			if frozen, err = w.frozen(ctx, tx, keys); err != nil {
				return fmt.Errorf("--target-where: %w", err)
			}
		}
		if w.dst.family == "mysql" && w.t.targetWhere != "" && !fresh {
			if _, err := tx.ExecContext(ctx, mysqlCondUpdate(w.t, n), args...); err != nil {
				return err
			}
		}
		bulk := errNoBulk
		switch {
		case w.dst.family == "sqlserver" && n >= msBulkRows:
			bulk = w.msBulkUpsert(ctx, tx, args)
		case w.dst.family == "postgres" && !w.dst.cockroach && n >= pgBulkRows:
			bulk = w.pgBulkUpsert(ctx, conn, tx, args)
		}
		if bulk != nil && bulk != errNoBulk {
			return bulk
		}
		if bulk == errNoBulk {
			stmt := w.full
			if n < w.limit {
				stmt = upsertSQL(w.dst.family, w.t, n, w.types)
			}
			if _, err := tx.ExecContext(ctx, stmt, args...); err != nil {
				return err
			}
		}
		if len(w.t.targetAdd) > 0 {
			written := slices.DeleteFunc(keys, func(k []any) bool { return frozen[keyText(w.t, k)] })
			sets := make([]string, len(w.t.targetAdd))
			for i, x := range w.t.targetAdd {
				sets[i] = quoteIdent(w.dst.family, x.name) + " = (" + x.expr + ")"
			}
			if err := w.byColumns(ctx, tx, idx, written, "UPDATE "+dstRef(w.dst.family, w.t)+" SET "+strings.Join(sets, ", "), ""); err != nil {
				return fmt.Errorf("--target-add: %w", err)
			}
		}
		page = page[n*per:]
	}
	return nil
}

// delete removes the rows with these canonical primary keys, or does what
// Options.OnDelete says instead.
func (w *writer) delete(ctx context.Context, tx *sql.Tx, keys [][]any) error {
	switch w.t.onDelete {
	case "":
		return w.byKeys(ctx, tx, keys, "DELETE FROM "+dstRef(w.dst.family, w.t))
	case "keep":
		return nil
	}
	return w.byKeys(ctx, tx, keys, "UPDATE "+dstRef(w.dst.family, w.t)+" SET "+w.t.onDelete)
}

// clearUnique deletes the target's rows that hold a value of a unique
// index one of rows is about to take: a source row whose change comes
// later in the log gave it up, so that change rewrites the row.
func (w *writer) clearUnique(ctx context.Context, tx *sql.Tx, rows []any) error {
	per := len(w.t.cols)
	for _, ix := range w.t.indexes {
		if !ix.unique || ix.problem != "" {
			continue
		}
		idx := make([]int, len(ix.cols))
		for i, n := range ix.cols {
			idx[i] = slices.Index(w.t.cols, w.t.col(n))
		}
		var vals [][]any
		for at := 0; at < len(rows); at += per {
			v := rowKey(idx, rows, at)
			if !slices.Contains(v, nil) {
				vals = append(vals, v)
			}
		}
		if err := w.byColumns(ctx, tx, idx, vals, "DELETE FROM "+dstRef(w.dst.family, w.t), w.t.targetWhere); err != nil {
			return fmt.Errorf("index %s: %w", ix.name, err)
		}
	}
	return nil
}

// empty does to every row what delete does to some, for a TRUNCATE.
func (w *writer) empty(ctx context.Context, tx *sql.Tx) error {
	q := "DELETE FROM " + dstRef(w.dst.family, w.t)
	switch w.t.onDelete {
	case "keep":
		return nil
	case "":
	default:
		q = "UPDATE " + dstRef(w.dst.family, w.t) + " SET " + w.t.onDelete
	}
	if w.t.targetWhere != "" {
		q += " WHERE (" + w.t.targetWhere + ")"
	}
	_, err := tx.ExecContext(ctx, q)
	return err
}

// byKeys runs stmt, an UPDATE or DELETE, on the rows with these canonical
// primary keys that match Options.TargetWhere.
func (w *writer) byKeys(ctx context.Context, tx *sql.Tx, keys [][]any, stmt string) error {
	return w.byColumns(ctx, tx, keyIndexes(w.t), keys, stmt, w.t.targetWhere)
}

// byColumns runs stmt on the rows whose columns of t.cols at idx hold one of
// keys and that match cond, when set.
func (w *writer) byColumns(ctx context.Context, tx *sql.Tx, idx []int, keys [][]any, stmt, cond string) error {
	return w.matchKeys(idx, keys, func(match string, args []any) error {
		q := stmt + " WHERE (" + match + ")"
		if cond != "" {
			q += " AND (" + cond + ")"
		}
		_, err := tx.ExecContext(ctx, q, args...)
		return err
	})
}

// frozen returns, by keyText, those of keys whose target row exists and does
// not match Options.TargetWhere: the rows an upsert leaves as they are.
func (w *writer) frozen(ctx context.Context, tx *sql.Tx, keys [][]any) (map[string]bool, error) {
	idx := keyIndexes(w.t)
	probe := &table{}
	for _, i := range idx {
		c := w.specs[i]
		if c == nil {
			c = &column{name: w.t.cols[i].out(), kind: w.t.cols[i].kind}
		}
		probe.cols = append(probe.cols, c)
	}
	out := map[string]bool{}
	err := w.matchKeys(idx, keys, func(match string, args []any) error {
		q := "SELECT " + selectList(w.dst.family, probe) + " FROM " + dstRef(w.dst.family, w.t) +
			" WHERE (" + match + ") AND CASE WHEN (" + w.t.targetWhere + ") THEN 0 ELSE 1 END = 1"
		rows, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		vals, _, err := readPage(rows, probe, nil)
		for at := 0; at < len(vals); at += len(idx) {
			out[keyText(w.t, vals[at:at+len(idx)])] = true
		}
		return err
	})
	return out, err
}

// matchKeys calls fn with a condition that matches the rows whose columns of
// t.cols at idx hold one of keys, and its arguments, for a chunk of keys at a
// time.
func (w *writer) matchKeys(idx []int, keys [][]any, fn func(match string, args []any) error) error {
	per := min(500, maxParams(w.dst.family)/len(idx))
	for len(keys) > 0 {
		chunk := keys[:min(per, len(keys))]
		keys = keys[len(chunk):]
		var args []any
		for _, key := range chunk {
			for j, v := range key {
				b, err := w.value(idx[j], v)
				if err != nil {
					return err
				}
				args = append(args, keyArg(w.dst.family, w.t.cols[idx[j]].kind, w.types[idx[j]], b))
			}
		}
		names := make([]string, len(idx))
		casts := make([]string, len(idx))
		for j, i := range idx {
			names[j], casts[j] = w.t.cols[i].out(), w.types[i]
		}
		if w.dst.family != "sqlserver" {
			casts = nil
		}
		if err := fn(keyMatch(w.dst.family, names, len(chunk), casts), args); err != nil {
			return err
		}
	}
	return nil
}

// readPage returns the page's canonical values, row after row, and the raw
// key values of its last row, which the next page starts after.
func readPage(rows *sql.Rows, t *table, keyIdx []int) ([]any, []any, error) {
	defer rows.Close()
	var out, last []any
	raw := make([]any, len(t.cols))
	ptrs := make([]any, len(t.cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		for i, c := range t.cols {
			v, err := normalize(c.kind, raw[i])
			if err != nil {
				return nil, nil, fmt.Errorf("%s: %w", c.name, err)
			}
			if s, ok := v.(string); ok && c.kind == kindString && c.fixed {
				v = strings.TrimRight(s, " ")
			}
			out = append(out, v)
		}
		last = make([]any, len(keyIdx))
		for i, k := range keyIdx {
			last[i] = raw[k]
			if b, ok := raw[k].([]byte); ok && t.cols[k].kind != kindBytes {
				last[i] = string(b)
			}
		}
	}
	return out, last, rows.Err()
}
