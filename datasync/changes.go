package datasync

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Sync copies the source's tables to the target like Copy, then applies
// the changes the source commits: rows inserted, updated and deleted.
// Changes are read from the source's own change log — the binary log of
// MySQL and MariaDB, logical replication from PostgreSQL, change data
// capture on SQL Server, and on SQLite, which has none, a log table that
// triggers on the synced tables fill — starting at the position recorded before the copy
// began, so nothing committed during the copy is missed. Options.SourceURL
// is needed for MySQL, MariaDB and PostgreSQL.
//
// Each batch of changes is applied in one transaction together with the
// log position it reaches, so Sync, like Copy, continues where an
// interrupted run stopped. Sync follows changes until ctx is cancelled,
// then returns nil; with Options.Once it returns as soon as it has caught
// up with the source.
//
// A change to the columns or primary key of a table being synced stops
// Sync with an error; the table has to be copied again.
func Sync(ctx context.Context, opts Options) error {
	return run(ctx, opts, true)
}

// feed reads the primary keys of the rows that changed on the source, in
// the order the source committed them.
type feed interface {
	// start prepares the source for a new job and returns where its change
	// log ends now: a copy that starts after it sees every change before it.
	start(ctx context.Context) (string, error)
	// marker returns a point in the change log after every change committed
	// so far, to pass to read as until.
	marker(ctx context.Context) (string, error)
	// read calls apply with the changes after from, a batch at a time,
	// until ctx is done or, when until is set, the batch that reaches it.
	read(ctx context.Context, from, until string, batch int, apply func(changeBatch) error) error
	// committed says the target holds every change up to pos.
	committed(ctx context.Context, pos string) error
	// check lists what keeps the job from following changes, changing
	// nothing: pos is the job's position, "" before it first followed, and
	// copied says which tables it has copied.
	check(ctx context.Context, pos string, copied func(*table) bool) []string
	close() error
}

// change is a source row that changed, by its primary key as the source's
// driver accepts it in a query; a nil key means the table was emptied.
type change struct {
	t   *table
	key []any
}

type changeBatch struct {
	changes []change
	pos     string
}

// newFeed opens the change log of the source for tables. pos is the job's
// recorded position, "" for a new job. cross is how tables were inspected.
// states says which tables the job has copied, all or part of: their
// capture (publication, capture instance, triggers) must still be there.
//
// reset makes a table's checkpoint say nothing is copied yet.
func newFeed(ctx context.Context, src *endpoint, opts Options, tables []*table, pos string, cross bool, states map[string]state, reset func(*table) error) (feed, error) {
	copied := func(t *table) bool { _, ok := states[t.id()]; return ok }
	if len(opts.Schemas) > 0 {
		return nil, errors.New("following the changes of several schemas is not supported yet; use Copy")
	}
	switch src.family {
	case "mysql":
		return newBinlogFeed(ctx, src, opts, tables, cross)
	case "postgres":
		return newPGFeed(ctx, src, opts, tables, pos, cross, copied)
	case "sqlserver":
		return newMSFeed(ctx, src, tables, pos, cross, copied, reset)
	case "sqlite":
		return newSQLiteFeed(ctx, src, tables, pos, cross, copied)
	}
	return nil, fmt.Errorf("following the changes of %s is not supported", src.family)
}

// checkFollow runs the checks following changes needs, changing nothing.
func checkFollow(ctx context.Context, src *endpoint, opts Options, tables []*table, cross bool, states map[string]state) error {
	changes, started := states[changesRow]
	if !started && len(states) > 0 {
		return notFollowed(opts.Job)
	}
	f, err := newFeed(ctx, src, opts, tables, "", cross, states, nil)
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	defer func() { _ = f.close() }()
	if problems := f.check(ctx, changes.pos, func(t *table) bool { _, ok := states[t.id()]; return ok }); len(problems) > 0 {
		return fmt.Errorf("cannot follow changes:\n  %s", strings.Join(problems, "\n  "))
	}
	return nil
}

func notFollowed(job string) error {
	return fmt.Errorf("job %s was copied without following changes; run sync drop for it, or pick another job", job)
}

func follow(ctx context.Context, src *endpoint, dst store, f feed, opts Options, from state) error {
	until := ""
	if opts.Once {
		var err error
		if until, err = f.marker(ctx); err != nil {
			return fmt.Errorf("source: %w", err)
		}
	}
	total := from.rows
	err := f.read(ctx, from.pos, until, opts.Batch, func(b changeBatch) error {
		n, err := applyChanges(context.WithoutCancel(ctx), src, dst, b, opts, total)
		if err != nil {
			return err
		}
		total += n
		return f.committed(ctx, b.pos)
	})
	if !opts.Once && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

// applyChanges reads the current version of every changed row from the
// source and writes it to the target, deleting the rows the source no
// longer has, together with the batch's position.
func applyChanges(ctx context.Context, src *endpoint, dst store, b changeBatch, opts Options, total int64) (int64, error) {
	var work []tableChanges
	keys := map[*table][][]any{}
	byTable := map[*table]int{}
	seen := map[string]bool{}
	for _, c := range b.changes {
		i, ok := byTable[c.t]
		if !ok {
			i = len(work)
			byTable[c.t] = i
			work = append(work, tableChanges{t: c.t})
		}
		if c.key == nil {
			work[i].empty = true
			continue
		}
		id := c.t.id() + "\x00" + fmt.Sprintf("%#v", c.key)
		if seen[id] {
			continue
		}
		seen[id] = true
		keys[c.t] = append(keys[c.t], c.key)
	}
	var n int64
	for i := range work {
		wk := &work[i]
		var err error
		if wk.rows, wk.gone, err = refetch(ctx, src, wk.t, keys[wk.t]); err != nil {
			return 0, fmt.Errorf("source %s: %w", wk.t.id(), err)
		}
		n += int64(len(keys[wk.t]))
	}
	if err := dst.writeChanges(ctx, work, b.pos, total+n); err != nil {
		return 0, err
	}
	if opts.Progress != nil {
		for _, wk := range work {
			opts.Progress(Progress{Table: wk.t.id(), Changes: len(keys[wk.t]), Emptied: wk.empty})
		}
	}
	return n, nil
}

// batcher gathers changes into batches that end at transaction
// boundaries of the change log.
type batcher struct {
	apply           func(changeBatch) error
	size            int
	pending         []change
	saved, boundary string
}

func newBatcher(from string, size int, apply func(changeBatch) error) *batcher {
	return &batcher{apply: apply, size: size, saved: from, boundary: from}
}

func (b *batcher) add(c change) { b.pending = append(b.pending, c) }

// dirty says there is something to apply or a position to record.
func (b *batcher) dirty() bool { return len(b.pending) > 0 || b.boundary != b.saved }

// commit marks the end of a transaction at pos, applying the pending
// changes once there are enough of them.
func (b *batcher) commit(pos string) error {
	b.boundary = pos
	if len(b.pending) >= b.size {
		return b.flush()
	}
	return nil
}

// flush applies the pending changes, with the last boundary as position.
func (b *batcher) flush() error {
	if !b.dirty() {
		return nil
	}
	if err := b.apply(changeBatch{changes: b.pending, pos: b.boundary}); err != nil {
		return err
	}
	b.pending, b.saved = nil, b.boundary
	return nil
}

// lostCapture is the error for a table whose capture disappeared since the
// job last ran.
func lostCapture(t *table) error {
	return fmt.Errorf("%s was dropped or recreated on the source since the last run, so its changes in between are lost; copy it again", t.id())
}

// idleWait is how long a feed waits for more of the log before it applies
// what it has.
const idleWait = 200 * time.Millisecond

// reshaped reports a synced table whose columns or key on the source no
// longer match the ones the job started with.
func reshaped(ctx context.Context, src *endpoint, cross bool, tables []*table, why string) error {
	now, err := inspect(ctx, src.conn, src.family, cross, schemas(tables, func(t *table) string { return t.schema }))
	if err != nil {
		return err
	}
	for _, t := range tables {
		i := slices.IndexFunc(now, func(x *table) bool { return x.schema == t.schema && x.name == t.name })
		if i >= 0 && !sameShape(t, now[i]) {
			if added := grown(t, now[i]); added != nil {
				return &schemaChange{table: t.id(), added: added}
			}
		}
		if i < 0 || !sameShape(t, now[i]) {
			return fmt.Errorf("%s changed on the source (%s); copy it again", t.id(), why)
		}
	}
	return nil
}

// schemaChange is what a feed stops with when a synced table gained
// columns after its last one on the source: Sync adds them to the target,
// copies the table again and goes on.
type schemaChange struct {
	table string
	added []string
}

func (e *schemaChange) Error() string {
	return fmt.Sprintf("%s gained columns %s on the source", e.table, strings.Join(e.added, ", "))
}

// grown returns the columns b has after the columns of a, when b is a with
// columns added at the end and the same primary key.
func grown(a, b *table) []string {
	cols := a.sourceCols()
	if len(b.cols) <= len(cols) || len(a.key) != len(b.key) {
		return nil
	}
	for i, c := range cols {
		if c.name != b.cols[i].name || c.native != b.cols[i].native {
			return nil
		}
	}
	for i, k := range a.key {
		if k.name != b.key[i].name {
			return nil
		}
	}
	var added []string
	for _, c := range b.cols[len(cols):] {
		added = append(added, c.name)
	}
	return added
}

func sameShape(a, b *table) bool {
	cols := a.sourceCols()
	if len(cols) != len(b.cols) || len(a.key) != len(b.key) {
		return false
	}
	for i, c := range cols {
		if c.name != b.cols[i].name || c.native != b.cols[i].native {
			return false
		}
	}
	for i, k := range a.key {
		if k.name != b.key[i].name {
			return false
		}
	}
	return true
}

// refetch reads the rows with these keys from the source and returns their
// canonical values, row after row, and the canonical keys of the rows the
// source does not have.
func refetch(ctx context.Context, src *endpoint, t *table, keys [][]any) ([]any, [][]any, error) {
	names := make([]string, len(t.key))
	idx := make([]int, len(t.key))
	for i, k := range t.key {
		names[i], idx[i] = k.name, slices.Index(t.cols, k)
	}
	per := min(500, maxParams(src.family)/len(names))
	found := map[string]bool{}
	var rows []any
	for rest := keys; len(rest) > 0; {
		chunk := rest[:min(per, len(rest))]
		rest = rest[len(chunk):]
		var args []any
		for _, k := range chunk {
			for i, v := range k {
				args = append(args, keyArg(src.family, t.key[i].kind, t.key[i].native, v))
			}
		}
		q := "SELECT " + selectList(src.family, t) + " FROM " + srcRef(src.family, t) +
			" WHERE (" + keyMatch(src.family, names, len(chunk), nil) + ")"
		if t.where != "" {
			q += " AND (" + t.where + ")"
		}
		if src.family == "mysql" {
			q += " LOCK IN SHARE MODE"
		}
		r, err := src.conn.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, nil, err
		}
		page, _, err := readPage(r, t, nil)
		if err != nil {
			return nil, nil, err
		}
		for i := 0; i < len(page); i += len(t.cols) {
			key := make([]any, len(idx))
			for j, c := range idx {
				key[j] = page[i+c]
			}
			found[keyID(key)] = true
		}
		rows = append(rows, page...)
	}
	var gone [][]any
	for _, raw := range keys {
		key := make([]any, len(raw))
		for i, v := range raw {
			c := t.key[i]
			var err error
			if key[i], err = normalize(c.kind, v); err != nil {
				return nil, nil, fmt.Errorf("%s: %w", c.name, err)
			}
			if s, ok := key[i].(string); ok && c.kind == kindString && c.fixed {
				key[i] = strings.TrimRight(s, " ")
			}
		}
		if !found[keyID(key)] {
			gone = append(gone, key)
		}
	}
	return rows, gone, nil
}

func keyID(key []any) string {
	if s, err := encodeKey(key); err == nil {
		return s
	}
	return fmt.Sprintf("%#v", key)
}

// keyArg is the argument a key column of family is compared with. MySQL
// compares a BIT column with a number, not a binary string; SQL Server
// sends a time.Time as datetimeoffset, which a date, time or datetime2
// column cannot be compared with.
func keyArg(family string, k kind, native string, v any) any {
	switch x := v.(type) {
	case []byte:
		if family == "mysql" && strings.HasPrefix(strings.ToLower(native), "bit") {
			var n uint64
			for _, c := range x {
				n = n<<8 | uint64(c)
			}
			return n
		}
	case time.Time:
		if family == "sqlserver" {
			switch k {
			case kindDate:
				return x.Format("2006-01-02")
			case kindTime:
				return x.Format("15:04:05.9999999")
			case kindTimestamp:
				return x.Format("2006-01-02T15:04:05.9999999")
			}
		}
	}
	return v
}
