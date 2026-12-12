package datasync

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/linzeyan/migrate"
)

// store is where a job writes: a SQL database, or a document store with no
// transactions. Each write lands together with its checkpoint or, on a
// store without transactions, before it, so a rerun repeats it; pages are
// upserts and changes are reread from the source, so repeating one changes
// nothing.
type store interface {
	family() string
	// states returns the job's checkpoints by table; none before the job
	// first ran.
	states(ctx context.Context) (map[string]state, error)
	// forget removes the job's checkpoints.
	forget(ctx context.Context) error
	// reset makes the checkpoint of table tbl say nothing is copied yet.
	reset(ctx context.Context, tbl string) error
	// prepare names the tables for the target, checks that every value will
	// fit before anything is written, and makes room for checkpoints.
	prepare(ctx context.Context, src *endpoint, opts Options, tables []*table) error
	// createTables makes the tables or collections the job writes.
	createTables(ctx context.Context, tables []*table) error
	// addIndexes creates the indexes of tables the target does not hold
	// yet, after the copy, so that rows go in without updating them.
	addIndexes(ctx context.Context, tables []*table) error
	// fork is another store writing to the same target over its own
	// connection, set up as this one is after createTables, to copy tables
	// at the same time; nil when the target is better written by one.
	fork(ctx context.Context) (store, error)
	// pageSize is how many rows of t one page holds.
	pageSize(t *table) int
	// writePage writes a page of t's canonical rows and t's checkpoint st.
	writePage(ctx context.Context, t *table, page []any, st state) error
	// writeChanges applies changed rows and the change log position pos.
	writeChanges(ctx context.Context, work []tableChanges, pos string, total int64) error
	close() error
}

// tableChanges is what a batch of changes does to one table: empty it
// first, delete the gone keys, then write rows.
type tableChanges struct {
	t     *table
	empty bool
	gone  [][]any
	rows  []any
}

// openStore opens the target named by opts.TargetURL, or else the database
// opts.Target.
func openStore(ctx context.Context, opts Options) (store, error) {
	if opts.TargetURL != "" {
		return openDocStore(ctx, opts)
	}
	dst, err := open(ctx, opts.Target, opts.TargetDialect)
	if err != nil {
		return nil, err
	}
	return &sqlStore{dst: dst, db: opts.Target, dialect: opts.TargetDialect, job: opts.Job, writers: map[*table]*writer{}}, nil
}

// sqlStore writes to a SQL database, each call in one transaction.
type sqlStore struct {
	dst     *endpoint
	db      *sql.DB
	dialect migrate.Dialect
	src     string
	job     string
	batch   int
	fold    folding
	writers map[*table]*writer
	// indexed names the target tables of the tables that have indexes.
	indexed []*table
	// check makes createTables report what it would refuse, and write
	// nothing.
	check bool
}

func (s *sqlStore) family() string { return s.dst.family }

func (s *sqlStore) prepare(ctx context.Context, src *endpoint, opts Options, tables []*table) error {
	s.src, s.batch, s.check = src.family, opts.Batch, opts.check
	rename(opts, s.dst.family, tables)
	var err error
	if s.fold, err = targetFolding(ctx, s.dst); err != nil {
		return fmt.Errorf("target: %w", err)
	}
	problems := checkNames(s.dst.family, s.fold, tables)
	problems = append(problems, applyTypes(s.dst.family, tables, opts.Types)...)
	if len(problems) == 0 {
		if problems, err = checkConversions(ctx, src, s.dst.family, tables); err != nil {
			return fmt.Errorf("source: %w", err)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	if opts.check {
		return nil
	}
	return ensureTable(ctx, s.dst, "", stateTable, nil, s.fold, nil)
}

func (s *sqlStore) states(ctx context.Context) (map[string]state, error) {
	if ok, err := tableExists(ctx, s.dst, StateTable); err != nil || !ok {
		return map[string]state{}, err
	}
	return loadStates(ctx, s.dst, s.job)
}

func (s *sqlStore) forget(ctx context.Context) error {
	if ok, err := tableExists(ctx, s.dst, StateTable); err != nil || !ok {
		return err
	}
	_, err := s.dst.conn.ExecContext(ctx, `DELETE FROM `+quoteIdent(s.dst.family, StateTable)+` WHERE job = `+placeholder(s.dst.family, 1), s.job)
	return err
}

func (s *sqlStore) reset(ctx context.Context, tbl string) error {
	return inTx(ctx, s.dst, func(tx *sql.Tx) error { return saveState(ctx, tx, s.dst, s.job, tbl, false, nil, 0) })
}

func (s *sqlStore) createTables(ctx context.Context, tables []*table) error {
	in := schemas(tables, func(t *table) string { return t.dstSchema })
	existing, err := inspect(ctx, s.dst.conn, s.dst.family, true, in)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if s.check {
		return s.checkTables(tables, existing)
	}
	for _, t := range tables {
		if err := ensureTable(ctx, s.dst, s.src, t, existing, s.fold, func() error { return s.reset(ctx, t.id()) }); err != nil {
			return err
		}
	}
	created, err := inspect(ctx, s.dst.conn, s.dst.family, true, in)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	for _, t := range tables {
		if name, _, ok := missingColumns(t, created, s.fold); ok && len(t.indexes) > 0 {
			s.indexed = append(s.indexed, &table{schema: t.dstSchema, name: name})
		}
		if s.writers[t], err = newWriter(s.dst, s.src, t, targetSpecs(t, created, s.fold), s.batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *sqlStore) addIndexes(ctx context.Context, tables []*table) error {
	if len(s.indexed) == 0 {
		return nil
	}
	if err := inspectIndexes(ctx, s.dst.conn, s.dst.family, s.indexed); err != nil {
		return fmt.Errorf("target: %w", err)
	}
	for _, h := range s.indexed {
		for _, t := range tables {
			if s.fold.target(h, t) {
				createIndexes(ctx, s.dst, s.src, t, h.indexes, s.fold)
			}
		}
	}
	return nil
}

// checkTables lists what ensureTable would refuse: a table it cannot create,
// a column an existing table lacks that it would not add.
func (s *sqlStore) checkTables(tables, existing []*table) error {
	var problems []string
	for _, t := range tables {
		name, missing, ok := missingColumns(t, existing, s.fold)
		if !ok {
			if _, err := createTable(s.dst.family, s.src, t); err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", t.id(), err))
			}
			continue
		}
		for _, n := range missing {
			if _, err := addable(s.dst.family, s.src, t, name, n); err != nil {
				problems = append(problems, err.Error())
			} else if !t.grow {
				problems = append(problems, fmt.Sprintf("target table %s has no column %s; add it or drop the table", name, n))
			}
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	return nil
}

func (s *sqlStore) pageSize(t *table) int { return s.writers[t].limit }

func (s *sqlStore) writePage(ctx context.Context, t *table, page []any, st state) error {
	key, err := encodedKey(st.lastKey)
	if err != nil {
		return err
	}
	return inTx(ctx, s.dst, func(tx *sql.Tx) error {
		if err := s.writers[t].upsert(ctx, s.dst.conn, tx, page, t.created); err != nil {
			return err
		}
		return saveState(ctx, tx, s.dst, s.job, t.id(), st.done, key, st.rows)
	})
}

func (s *sqlStore) writeChanges(ctx context.Context, work []tableChanges, pos string, total int64) error {
	return inTx(ctx, s.dst, func(tx *sql.Tx) error {
		for _, wk := range work {
			w := s.writers[wk.t]
			if wk.empty {
				if err := w.empty(ctx, tx); err != nil {
					return fmt.Errorf("%s: %w", wk.t.id(), err)
				}
			}
			if wk.t.hasUnique() {
				if err := w.clearUnique(ctx, tx, wk.rows); err != nil {
					return fmt.Errorf("%s: %w", wk.t.id(), err)
				}
			}
			if err := w.delete(ctx, tx, wk.gone); err != nil {
				return fmt.Errorf("%s: %w", wk.t.id(), err)
			}
			if err := w.upsert(ctx, s.dst.conn, tx, wk.rows, false); err != nil {
				return fmt.Errorf("%s: %w", wk.t.id(), err)
			}
		}
		return saveState(ctx, tx, s.dst, s.job, changesRow, false, pos, total)
	})
}

func (s *sqlStore) close() error { return s.dst.conn.Close() }

// fork shares s's writers, which a table's copy alone uses. SQLite takes
// one writer at a time.
func (s *sqlStore) fork(ctx context.Context) (store, error) {
	if s.dst.family == "sqlite" {
		return nil, nil
	}
	dst, err := open(ctx, s.db, s.dialect)
	if err != nil {
		return nil, err
	}
	c := *s
	c.dst = dst
	return &c, nil
}

// encodedKey is how a checkpoint records the last key of a page: nil
// before the first page.
func encodedKey(key []any) (any, error) {
	if key == nil {
		return nil, nil
	}
	s, err := encodeKey(key)
	if err != nil {
		return nil, err
	}
	return s, nil
}
