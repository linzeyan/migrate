package datasync

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// pgFeed reads changes from PostgreSQL by logical replication: a
// publication of the synced tables and a pgoutput replication slot, both
// named after the job's slot.
type pgFeed struct {
	src     *endpoint
	cross   bool
	url     string
	schema  string
	tables  []*table
	slot    string
	flushed pglogrepl.LSN
}

// pgMessagePrefix marks the logical decoding messages a feed writes to find
// the end of the log.
const pgMessagePrefix = "migrate_sync"

func newPGFeed(ctx context.Context, src *endpoint, opts Options, tables []*table, pos string, cross bool, copied func(*table) bool) (*pgFeed, error) {
	var level, schema string
	if err := src.conn.QueryRowContext(ctx, `SELECT current_setting('wal_level'), current_schema()`).Scan(&level, &schema); err != nil {
		return nil, err
	}
	if level != "logical" {
		return nil, fmt.Errorf("cannot follow changes: wal_level is %s, not logical (set wal_level = logical and restart the server)", level)
	}
	if opts.SourceURL == "" {
		return nil, errors.New("following PostgreSQL changes needs Options.SourceURL")
	}
	u, err := url.Parse(opts.SourceURL)
	if err != nil {
		return nil, errors.New("invalid source URL")
	}
	q := u.Query()
	q.Set("replication", "database")
	u.RawQuery = q.Encode()
	f := &pgFeed{src: src, cross: cross, url: u.String(), schema: schema, tables: tables}
	if pos != "" {
		if f.slot, _, err = parsePGPos(pos); err != nil {
			return nil, err
		}
		if err := f.publish(ctx, copied); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// schemaOf is the schema of t on the source.
func (f *pgFeed) schemaOf(t *table) string {
	if t.schema != "" {
		return t.schema
	}
	return f.schema
}

func (f *pgFeed) qualified(t *table) string {
	return tableRef("postgres", f.schemaOf(t), t.name)
}

// published says which of the feed's tables the publication pub holds.
func (f *pgFeed) published(ctx context.Context, pub string) (map[*table]bool, error) {
	rows, err := f.src.conn.QueryContext(ctx, `SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1`, pub)
	if err != nil {
		return nil, err
	}
	have := map[*table]bool{}
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			rows.Close()
			return nil, err
		}
		for _, t := range f.tables {
			if f.schemaOf(t) == schema && t.name == name {
				have[t] = true
			}
		}
	}
	return have, closeRows(rows)
}

// publish creates the job's publication, or adds the tables it lacks.
func (f *pgFeed) publish(ctx context.Context, copied func(*table) bool) error {
	have, err := f.published(ctx, f.slot)
	if err != nil {
		return err
	}
	var exists bool
	if err := f.src.conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, f.slot).Scan(&exists); err != nil {
		return err
	}
	var add []string
	for _, t := range f.tables {
		if !have[t] {
			if exists && copied(t) {
				return lostCapture(t)
			}
			add = append(add, f.qualified(t))
		}
	}
	switch {
	case !exists:
		_, err = f.src.conn.ExecContext(ctx, `CREATE PUBLICATION `+quoteIdent("postgres", f.slot)+` FOR TABLE `+strings.Join(add, ", "))
	case len(add) > 0:
		_, err = f.src.conn.ExecContext(ctx, `ALTER PUBLICATION `+quoteIdent("postgres", f.slot)+` ADD TABLE `+strings.Join(add, ", "))
	}
	return err
}

func (f *pgFeed) check(ctx context.Context, pos string, copied func(*table) bool) []string {
	var problems []string
	conn, err := pgconn.Connect(ctx, f.url)
	if err == nil {
		_, err = pglogrepl.IdentifySystem(ctx, conn)
		_ = conn.Close(ctx)
	}
	if err != nil {
		problems = append(problems, "open a replication connection (needs the REPLICATION attribute and a pg_hba.conf line for replication): "+err.Error())
	}
	in := schemas(f.tables, f.schemaOf)
	rows, err := f.src.conn.QueryContext(ctx, `SELECT schemaname, tablename FROM pg_tables WHERE schemaname = ANY($1)
		AND tableowner <> current_user AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)`, in)
	if err != nil {
		return append(problems, err.Error())
	}
	foreign := map[string]bool{}
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			rows.Close()
			return append(problems, err.Error())
		}
		foreign[schema+"\x00"+name] = true
	}
	if err := closeRows(rows); err != nil {
		return append(problems, err.Error())
	}
	var others []string
	for _, t := range f.tables {
		if foreign[f.schemaOf(t)+"\x00"+t.name] {
			others = append(others, t.id())
		}
	}
	if len(others) > 0 {
		problems = append(problems, "publishing a table needs owning it, and the user does not own "+strings.Join(others, ", "))
	}
	if pos == "" {
		return problems
	}
	slot, _, err := parsePGPos(pos)
	if err != nil {
		return append(problems, err.Error())
	}
	var exists bool
	if err := f.src.conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, slot).Scan(&exists); err != nil {
		return append(problems, err.Error())
	}
	if !exists {
		problems = append(problems, "the job's replication slot "+slot+" is gone; run sync drop for the job and copy again")
	}
	have, err := f.published(ctx, slot)
	if err != nil {
		return append(problems, err.Error())
	}
	for _, t := range f.tables {
		if copied(t) && !have[t] {
			problems = append(problems, lostCapture(t).Error())
		}
	}
	return problems
}

func (f *pgFeed) start(ctx context.Context) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	f.slot = "migrate_sync_" + hex.EncodeToString(b)
	if err := f.publish(ctx, func(*table) bool { return false }); err != nil {
		return "", err
	}
	var lsn string
	if err := f.src.conn.QueryRowContext(ctx, `SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')`, f.slot).Scan(&lsn); err != nil {
		return "", fmt.Errorf("create replication slot: %w", err)
	}
	return f.slot + "@" + lsn, nil
}

// marker writes a logical decoding message to the log; read stops when it
// sees it.
func (f *pgFeed) marker(ctx context.Context) (string, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	nonce := hex.EncodeToString(b)
	if _, err := f.src.conn.ExecContext(ctx, `SELECT pg_logical_emit_message(false, $1, $2)`, pgMessagePrefix, nonce); err != nil {
		return "", err
	}
	return nonce, nil
}

func parsePGPos(s string) (string, pglogrepl.LSN, error) {
	slot, lsn, ok := strings.Cut(s, "@")
	if !ok {
		return "", 0, fmt.Errorf("invalid replication position %q", s)
	}
	n, err := pglogrepl.ParseLSN(lsn)
	if err != nil {
		return "", 0, fmt.Errorf("invalid replication position %q", s)
	}
	return slot, n, nil
}

type pgRelation struct {
	t      *table
	keyIdx []int
}

func (f *pgFeed) read(ctx context.Context, from, until string, batch int, apply func(changeBatch) error) error {
	slot, start, err := parsePGPos(from)
	if err != nil {
		return err
	}
	f.flushed = start
	conn, err := pgconn.Connect(ctx, f.url)
	if err != nil {
		return fmt.Errorf("replication connection: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	err = pglogrepl.StartReplication(ctx, conn, slot, start, pglogrepl.StartReplicationOptions{PluginArgs: []string{
		"proto_version '1'", "publication_names '" + slot + "'", "messages 'true'",
	}})
	if err != nil {
		return fmt.Errorf("start replication from slot %s: %w", slot, err)
	}
	status := func() error {
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: f.flushed})
	}
	relations := map[uint32]*pgRelation{}
	ignored := map[uint32]bool{}
	var xids []string
	var xid uint32
	b := newBatcher(from, batch, func(cb changeBatch) error {
		if err := f.waitVisible(ctx, xids); err != nil {
			return err
		}
		xids = nil
		return apply(cb)
	})
	keyOf := func(rel *pgRelation, tuple *pglogrepl.TupleData) ([]any, error) {
		key := make([]any, len(rel.keyIdx))
		for i, c := range rel.keyIdx {
			if tuple == nil || c >= len(tuple.Columns) {
				return nil, fmt.Errorf("%s: the change has no key", rel.t.name)
			}
			col := tuple.Columns[c]
			if col.DataType != pglogrepl.TupleDataTypeText {
				return nil, fmt.Errorf("%s: key column %s came as %c, not text", rel.t.name, rel.t.sourceCols()[c].name, col.DataType)
			}
			text := string(col.Data)
			key[i] = text
			if rel.t.sourceCols()[c].kind == kindBytes {
				if key[i], err = hex.DecodeString(strings.TrimPrefix(text, `\x`)); err != nil {
					return nil, fmt.Errorf("%s: key %q: %w", rel.t.name, text, err)
				}
			}
		}
		return key, nil
	}
	for {
		wait := 10 * time.Second
		if b.dirty() {
			wait = idleWait
		}
		msgCtx, cancel := context.WithTimeout(ctx, wait)
		raw, err := conn.ReceiveMessage(msgCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil && pgconn.Timeout(err) {
				if err := b.flush(); err != nil {
					return err
				}
				if err := status(); err != nil {
					return err
				}
				continue
			}
			return err
		}
		var data []byte
		switch m := raw.(type) {
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("replication: %s", m.Message)
		case *pgproto3.CopyData:
			data = m.Data
		default:
			continue
		}
		switch data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
			if err != nil {
				return err
			}
			if ka.ReplyRequested {
				if err := status(); err != nil {
					return err
				}
			}
			continue
		case pglogrepl.XLogDataByteID:
		default:
			continue
		}
		xld, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil {
			return err
		}
		msg, err := pglogrepl.Parse(xld.WALData)
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pglogrepl.RelationMessage:
			i := slices.IndexFunc(f.tables, func(t *table) bool { return f.schemaOf(t) == m.Namespace && t.name == m.RelationName })
			if i < 0 {
				ignored[m.RelationID] = true
				break
			}
			t := f.tables[i]
			var names []string
			for _, c := range m.Columns {
				names = append(names, c.Name)
			}
			prefix := len(names) <= len(t.sourceCols())
			for j := 0; prefix && j < len(names); j++ {
				prefix = names[j] == t.sourceCols()[j].name
			}
			if err := reshaped(ctx, f.src, f.cross, []*table{t}, "its definition changed"); err != nil {
				return err
			}
			// A relation with fewer columns is from before columns were
			// added, read again after a restart.
			if !prefix || slices.ContainsFunc(t.key, func(k *column) bool { return slices.Index(t.sourceCols(), k) >= len(names) }) {
				return fmt.Errorf("%s changed on the source (columns are now %s); copy it again", t.name, strings.Join(names, ", "))
			}
			rel := &pgRelation{t: t}
			for _, k := range t.key {
				rel.keyIdx = append(rel.keyIdx, slices.Index(t.sourceCols(), k))
			}
			relations[m.RelationID] = rel
		case *pglogrepl.InsertMessage:
			if rel := relations[m.RelationID]; rel != nil {
				key, err := keyOf(rel, m.Tuple)
				if err != nil {
					return err
				}
				b.add(change{t: rel.t, key: key})
			} else if !ignored[m.RelationID] {
				return fmt.Errorf("replication: change for unknown relation %d", m.RelationID)
			}
		case *pglogrepl.UpdateMessage:
			if rel := relations[m.RelationID]; rel != nil {
				if m.OldTuple != nil {
					key, err := keyOf(rel, m.OldTuple)
					if err != nil {
						return err
					}
					b.add(change{t: rel.t, key: key})
				}
				key, err := keyOf(rel, m.NewTuple)
				if err != nil {
					return err
				}
				b.add(change{t: rel.t, key: key})
			}
		case *pglogrepl.DeleteMessage:
			if rel := relations[m.RelationID]; rel != nil {
				key, err := keyOf(rel, m.OldTuple)
				if err != nil {
					return err
				}
				b.add(change{t: rel.t, key: key})
			}
		case *pglogrepl.TruncateMessage:
			for _, id := range m.RelationIDs {
				if rel := relations[id]; rel != nil {
					b.add(change{t: rel.t})
				}
			}
		case *pglogrepl.BeginMessage:
			xid = m.Xid
		case *pglogrepl.CommitMessage:
			xids = append(xids, fmt.Sprint(xid))
			if err := b.commit(slot + "@" + m.TransactionEndLSN.String()); err != nil {
				return err
			}
		case *pglogrepl.LogicalDecodingMessage:
			if until != "" && m.Prefix == pgMessagePrefix && string(m.Content) == until {
				return b.flush()
			}
		}
	}
}

// waitVisible waits until the transactions with these ids have finished
// committing: the server sends a transaction as soon as its commit is in
// the log, a moment before other sessions can see its rows.
func (f *pgFeed) waitVisible(ctx context.Context, xids []string) error {
	if len(xids) == 0 {
		return nil
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := f.src.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_stat_activity WHERE backend_xid::text = ANY($1)`, xids).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("transactions in the replication stream are still not visible after 30 seconds")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (f *pgFeed) committed(_ context.Context, pos string) error {
	_, lsn, err := parsePGPos(pos)
	if err != nil {
		return err
	}
	f.flushed = lsn
	return nil
}

func (f *pgFeed) close() error { return nil }
