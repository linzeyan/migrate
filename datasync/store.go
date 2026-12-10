package datasync

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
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
	// createTables makes the tables, indexes or collections the job writes.
	createTables(ctx context.Context, tables []*table) error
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
	return &sqlStore{dst: dst, job: opts.Job, writers: map[*table]*writer{}}, nil
}

// sqlStore writes to a SQL database, each call in one transaction.
type sqlStore struct {
	dst     *endpoint
	src     string
	job     string
	batch   int
	fold    folding
	writers map[*table]*writer
}

func (s *sqlStore) family() string { return s.dst.family }

func (s *sqlStore) prepare(ctx context.Context, src *endpoint, opts Options, tables []*table) error {
	s.src, s.batch = src.family, opts.Batch
	rename(opts.Names, opts.Rename, s.dst.family, tables)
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
	existing, err := inspect(ctx, s.dst.conn, s.dst.family, true)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	for _, t := range tables {
		if err := ensureTable(ctx, s.dst, s.src, t, existing, s.fold, func() error { return s.reset(ctx, t.name) }); err != nil {
			return err
		}
	}
	created, err := inspect(ctx, s.dst.conn, s.dst.family, true)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	for _, t := range tables {
		if s.writers[t], err = newWriter(s.dst, s.src, t, targetSpecs(t, created, s.fold), s.batch); err != nil {
			return err
		}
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
		if err := s.writers[t].upsert(ctx, tx, page); err != nil {
			return err
		}
		return saveState(ctx, tx, s.dst, s.job, t.name, st.done, key, st.rows)
	})
}

func (s *sqlStore) writeChanges(ctx context.Context, work []tableChanges, pos string, total int64) error {
	return inTx(ctx, s.dst, func(tx *sql.Tx) error {
		for _, wk := range work {
			w := s.writers[wk.t]
			if wk.empty {
				if err := w.empty(ctx, tx); err != nil {
					return fmt.Errorf("%s: %w", wk.t.name, err)
				}
			}
			if wk.t.hasUnique() {
				if err := w.clearUnique(ctx, tx, wk.rows); err != nil {
					return fmt.Errorf("%s: %w", wk.t.name, err)
				}
			}
			if err := w.delete(ctx, tx, wk.gone); err != nil {
				return fmt.Errorf("%s: %w", wk.t.name, err)
			}
			if err := w.upsert(ctx, tx, wk.rows); err != nil {
				return fmt.Errorf("%s: %w", wk.t.name, err)
			}
		}
		return saveState(ctx, tx, s.dst, s.job, changesRow, false, pos, total)
	})
}

func (s *sqlStore) close() error { return s.dst.conn.Close() }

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
