package datasync

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// sqliteFeed reads changes from a SQLite source, which keeps no change log
// of its own: triggers on every synced table write the keys of changed rows
// to a log table, migrate_sync_<id>, one per job. Positions are
// "<id>:<seq>".
type sqliteFeed struct {
	src    *endpoint
	cross  bool
	tables []*table
	id     string
	poll   time.Duration
	schema int64
}

func newSQLiteFeed(ctx context.Context, src *endpoint, tables []*table, pos string, cross bool, copied func(*table) bool) (*sqliteFeed, error) {
	f := &sqliteFeed{src: src, cross: cross, tables: tables, poll: 200 * time.Millisecond}
	if pos != "" {
		var err error
		if f.id, _, err = parseSQLitePos(pos); err != nil {
			return nil, err
		}
		for _, t := range tables {
			if !copied(t) {
				continue
			}
			ok, err := f.hasTriggers(ctx, t)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, lostCapture(t)
			}
		}
		if err := f.install(ctx); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func parseSQLitePos(s string) (string, int64, error) {
	id, seq, ok := strings.Cut(s, ":")
	n, err := strconv.ParseInt(seq, 10, 64)
	if !ok || err != nil {
		return "", 0, fmt.Errorf("invalid change log position %q", s)
	}
	return id, n, nil
}

func (f *sqliteFeed) logTable() string { return "migrate_sync_" + f.id }

func (f *sqliteFeed) trigger(t *table, op string) string {
	return f.logTable() + "_" + t.name + "_" + op
}

// install creates the log table and the triggers a table lacks.
func (f *sqliteFeed) install(ctx context.Context) error {
	q := func(s string) string { return quoteIdent("sqlite", s) }
	stmts := []string{`CREATE TABLE IF NOT EXISTS ` + q(f.logTable()) + ` (seq INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, k TEXT NOT NULL)`}
	for _, t := range f.tables {
		keys := func(row string) string {
			parts := make([]string, len(t.key))
			for i, k := range t.key {
				parts[i] = "quote(" + row + "." + q(k.name) + ")"
			}
			return strings.Join(parts, " || ',' || ")
		}
		ins := func(rows ...string) string {
			vals := make([]string, len(rows))
			for i, r := range rows {
				vals[i] = "(" + sqlString(t.name) + ", " + keys(r) + ")"
			}
			return "INSERT INTO " + q(f.logTable()) + " (tbl, k) VALUES " + strings.Join(vals, ", ") + ";"
		}
		stmts = append(stmts,
			`CREATE TRIGGER IF NOT EXISTS `+q(f.trigger(t, "ins"))+` AFTER INSERT ON `+q(t.name)+` BEGIN `+ins("NEW")+` END`,
			`CREATE TRIGGER IF NOT EXISTS `+q(f.trigger(t, "upd"))+` AFTER UPDATE ON `+q(t.name)+` BEGIN `+ins("OLD", "NEW")+` END`,
			`CREATE TRIGGER IF NOT EXISTS `+q(f.trigger(t, "del"))+` AFTER DELETE ON `+q(t.name)+` BEGIN `+ins("OLD")+` END`)
	}
	for _, s := range stmts {
		if _, err := f.src.conn.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("install change triggers: %w", err)
		}
	}
	return nil
}

func sqlString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func (f *sqliteFeed) check(ctx context.Context, pos string, copied func(*table) bool) []string {
	tx, err := f.src.conn.BeginTx(ctx, nil)
	if err == nil {
		_, err = tx.ExecContext(ctx, `CREATE TABLE migrate_sync_check (x)`)
		_ = tx.Rollback()
	}
	if err != nil {
		return []string{"sync adds triggers to the source, which it cannot write: " + err.Error()}
	}
	if pos == "" {
		return nil
	}
	if f.id, _, err = parseSQLitePos(pos); err != nil {
		return []string{err.Error()}
	}
	var problems []string
	for _, t := range f.tables {
		if !copied(t) {
			continue
		}
		ok, err := f.hasTriggers(ctx, t)
		if err != nil {
			return append(problems, err.Error())
		}
		if !ok {
			problems = append(problems, lostCapture(t).Error())
		}
	}
	return problems
}

func (f *sqliteFeed) start(ctx context.Context) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	f.id = hex.EncodeToString(b)
	if err := f.install(ctx); err != nil {
		return "", err
	}
	return f.id + ":0", nil
}

func (f *sqliteFeed) marker(ctx context.Context) (string, error) {
	var seq int64
	err := f.src.conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM `+quoteIdent("sqlite", f.logTable())).Scan(&seq)
	return strconv.FormatInt(seq, 10), err
}

func (f *sqliteFeed) read(ctx context.Context, from, until string, batch int, apply func(changeBatch) error) error {
	_, pos, err := parseSQLitePos(from)
	if err != nil {
		return err
	}
	end := int64(-1)
	if until != "" {
		if end, err = strconv.ParseInt(until, 10, 64); err != nil {
			return err
		}
	}
	if err := f.src.conn.QueryRowContext(ctx, `PRAGMA schema_version`).Scan(&f.schema); err != nil {
		return err
	}
	byName := map[string]*table{}
	for _, t := range f.tables {
		byName[t.name] = t
	}
	b := newBatcher(from, batch, apply)
	for {
		if err := f.checkSchema(ctx); err != nil {
			return err
		}
		rows, err := f.src.conn.QueryContext(ctx, `SELECT seq, tbl, k FROM `+quoteIdent("sqlite", f.logTable())+` WHERE seq > ? ORDER BY seq LIMIT ?`, pos, batch)
		if err != nil {
			return err
		}
		n := 0
		for rows.Next() {
			var tbl, k string
			if err := rows.Scan(&pos, &tbl, &k); err != nil {
				rows.Close()
				return err
			}
			n++
			t := byName[tbl]
			if t == nil {
				continue
			}
			key, err := parseQuoted(k)
			if err != nil || len(key) != len(t.key) {
				rows.Close()
				return fmt.Errorf("%s: change log key %q: %v", tbl, k, err)
			}
			b.add(change{t: t, key: key})
		}
		if err := closeRows(rows); err != nil {
			return err
		}
		if n > 0 {
			if err := b.commit(f.id + ":" + strconv.FormatInt(pos, 10)); err != nil {
				return err
			}
			if err := b.flush(); err != nil {
				return err
			}
		}
		if end >= 0 && pos >= end {
			return nil
		}
		if n == batch {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.poll):
		}
	}
}

// checkSchema stops the feed when a synced table changed shape or lost
// its triggers.
func (f *sqliteFeed) checkSchema(ctx context.Context) error {
	var v int64
	if err := f.src.conn.QueryRowContext(ctx, `PRAGMA schema_version`).Scan(&v); err != nil {
		return err
	}
	if v == f.schema {
		return nil
	}
	f.schema = v
	if err := reshaped(ctx, f.src, f.cross, f.tables, "its definition changed"); err != nil {
		return err
	}
	for _, t := range f.tables {
		ok, err := f.hasTriggers(ctx, t)
		if err != nil {
			return err
		}
		if !ok {
			return lostCapture(t)
		}
	}
	return nil
}

func (f *sqliteFeed) hasTriggers(ctx context.Context, t *table) (bool, error) {
	for _, op := range []string{"ins", "upd", "del"} {
		var n int
		if err := f.src.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name = ?`, f.trigger(t, op)).Scan(&n); err != nil {
			return false, err
		}
		if n == 0 {
			return false, nil
		}
	}
	return true, nil
}

// parseQuoted reads values written by SQLite's quote(), joined by commas:
// integers, reals, 'text' and X'blob'.
func parseQuoted(s string) ([]any, error) {
	var out []any
	for i := 0; i < len(s); {
		switch {
		case s[i] == '\'':
			var b strings.Builder
			j := i + 1
			for ; j < len(s); j++ {
				if s[j] == '\'' {
					if j+1 < len(s) && s[j+1] == '\'' {
						b.WriteByte('\'')
						j++
						continue
					}
					break
				}
				b.WriteByte(s[j])
			}
			if j >= len(s) {
				return nil, errors.New("unterminated text")
			}
			out = append(out, b.String())
			i = j + 1
		case s[i] == 'X' && i+1 < len(s) && s[i+1] == '\'':
			j := strings.IndexByte(s[i+2:], '\'')
			if j < 0 {
				return nil, errors.New("unterminated blob")
			}
			v, err := hex.DecodeString(s[i+2 : i+2+j])
			if err != nil {
				return nil, err
			}
			out = append(out, v)
			i += j + 3
		default:
			j := strings.IndexByte(s[i:], ',')
			if j < 0 {
				j = len(s) - i
			}
			lit := s[i : i+j]
			if n, err := strconv.ParseInt(lit, 10, 64); err == nil {
				out = append(out, n)
			} else if x, err := strconv.ParseFloat(lit, 64); err == nil {
				out = append(out, x)
			} else {
				return nil, fmt.Errorf("unexpected %q", lit)
			}
			i += j
		}
		if i < len(s) {
			if s[i] != ',' {
				return nil, fmt.Errorf("unexpected %q", s[i:])
			}
			i++
		}
	}
	return out, nil
}

// committed removes the log rows the target holds.
func (f *sqliteFeed) committed(ctx context.Context, pos string) error {
	_, seq, err := parseSQLitePos(pos)
	if err != nil {
		return err
	}
	_, err = f.src.conn.ExecContext(ctx, `DELETE FROM `+quoteIdent("sqlite", f.logTable())+` WHERE seq <= ?`, seq)
	return err
}

func (f *sqliteFeed) close() error { return nil }
