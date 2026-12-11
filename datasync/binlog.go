package datasync

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldrv "github.com/go-sql-driver/mysql"
)

// binlogFeed reads changes from the binary log of MySQL or MariaDB.
type binlogFeed struct {
	src    *endpoint
	cross  bool
	cfg    replication.BinlogSyncerConfig
	db     string
	tables map[string]*binlogTable
}

type binlogTable struct {
	t *table
	// db is the table's database.
	db     string
	keyIdx []int
	// keyFix turns a key value from the log into one the server compares
	// equal to the stored key.
	keyFix []func(any) (any, error)
}

func newBinlogFeed(ctx context.Context, src *endpoint, opts Options, tables []*table, cross bool) (*binlogFeed, error) {
	var logBin, format, image, version, db sql.NullString
	if err := src.conn.QueryRowContext(ctx, `SELECT @@GLOBAL.log_bin, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, VERSION(), DATABASE()`).
		Scan(&logBin, &format, &image, &version, &db); err != nil {
		return nil, err
	}
	var wrong []string
	if logBin.String != "1" && !strings.EqualFold(logBin.String, "ON") {
		wrong = append(wrong, "the binary log is off (start the server with log_bin)")
	}
	if !strings.EqualFold(format.String, "ROW") {
		wrong = append(wrong, "binlog_format is "+format.String+", not ROW")
	}
	if !strings.EqualFold(image.String, "FULL") {
		wrong = append(wrong, "binlog_row_image is "+image.String+", not FULL")
	}
	if len(wrong) > 0 {
		return nil, fmt.Errorf("cannot follow changes: %s", strings.Join(wrong, "; "))
	}
	if opts.SourceURL == "" {
		return nil, errors.New("following MySQL changes needs Options.SourceURL")
	}
	u, err := url.Parse(opts.SourceURL)
	if err != nil {
		return nil, errors.New("invalid source URL")
	}
	dsn, err := mysqldrv.ParseDSN("/?" + u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("source URL parameters: %w", err)
	}
	port := uint16(3306)
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("source URL port %q", p)
		}
		port = uint16(n)
	}
	pass, _ := u.User.Password()
	flavor := gomysql.MySQLFlavor
	if strings.Contains(strings.ToLower(version.String), "mariadb") {
		flavor = gomysql.MariaDBFlavor
	}
	f := &binlogFeed{src: src, cross: cross, db: db.String, tables: map[string]*binlogTable{}}
	f.cfg = replication.BinlogSyncerConfig{
		ServerID:                1<<30 + rand.Uint32N(1<<30),
		Flavor:                  flavor,
		Host:                    u.Hostname(),
		Port:                    port,
		User:                    u.User.Username(),
		Password:                pass,
		TLSConfig:               dsn.TLS,
		TimestampStringLocation: time.UTC,
		HeartbeatPeriod:         10 * time.Second,
		ReadTimeout:             30 * time.Second,
		Logger:                  slog.New(slog.DiscardHandler),
	}
	for _, t := range tables {
		bt := &binlogTable{t: t, db: t.schema}
		if bt.db == "" {
			bt.db = f.db
		}
		for _, k := range t.key {
			bt.keyIdx = append(bt.keyIdx, indexOf(t.sourceCols(), k))
			bt.keyFix = append(bt.keyFix, binlogKeyFix(k))
		}
		f.tables[bt.db+"\x00"+t.name] = bt
	}
	return f, nil
}

func indexOf(cols []*column, c *column) int {
	for i, x := range cols {
		if x == c {
			return i
		}
	}
	return -1
}

// binlogKeyFix converts what the log holds for key column c — integers
// without their sign, ENUM and SET as numbers, BIT as an integer, BINARY
// without its padding — back into the column's value.
func binlogKeyFix(c *column) func(any) (any, error) {
	t := parseType(c.native)
	base := strings.Fields(t.base + " x")[0]
	unsigned := strings.Contains(" "+t.base+" ", " unsigned ")
	switch {
	case unsigned:
		bits := map[string]uint{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "integer": 32, "bigint": 64}[base]
		return func(v any) (any, error) {
			if u, ok := v.(uint64); ok {
				return u, nil
			}
			n, err := toInt(v)
			if err != nil || bits == 0 {
				return v, err
			}
			u := uint64(n)
			if bits < 64 {
				u &= 1<<bits - 1
			}
			return u, nil
		}
	case base == "enum" || base == "set":
		labels := enumLabels(c.native)
		if base == "enum" {
			return func(v any) (any, error) {
				n, err := toInt(v)
				if err != nil || n < 1 || int(n) > len(labels) {
					return "", err
				}
				return labels[n-1], nil
			}
		}
		return func(v any) (any, error) {
			n, err := toInt(v)
			if err != nil {
				return nil, err
			}
			var on []string
			for i, l := range labels {
				if n&(1<<i) != 0 {
					on = append(on, l)
				}
			}
			return strings.Join(on, ","), nil
		}
	case base == "bit" && c.kind == kindBytes:
		return func(v any) (any, error) {
			n, err := toInt(v)
			if err != nil {
				return nil, err
			}
			b := binary.BigEndian.AppendUint64(nil, uint64(n))
			return b[8-c.size:], nil
		}
	case c.kind == kindBytes:
		return func(v any) (any, error) {
			var b []byte
			switch x := v.(type) {
			case string:
				b = []byte(x)
			case []byte:
				b = append([]byte{}, x...)
			default:
				return v, nil
			}
			for c.fixed && len(b) < c.size {
				b = append(b, 0)
			}
			return b, nil
		}
	}
	return func(v any) (any, error) {
		switch x := v.(type) {
		case string:
			return strings.Clone(x), nil
		case []byte:
			return string(x), nil
		}
		return v, nil
	}
}

// enumLabels reads the values of an ENUM or SET column type, in order.
func enumLabels(native string) []string {
	var out []string
	var cur strings.Builder
	in := false
	for i := strings.IndexByte(native, '(') + 1; i > 0 && i < len(native); i++ {
		ch := native[i]
		switch {
		case in && ch == '\'' && i+1 < len(native) && native[i+1] == '\'':
			cur.WriteByte('\'')
			i++
		case ch == '\'':
			if in {
				out = append(out, cur.String())
				cur.Reset()
			}
			in = !in
		case in:
			cur.WriteByte(ch)
		}
	}
	return out
}

type binlogPos struct {
	file string
	pos  uint32
}

func parseBinlogPos(s string) (binlogPos, error) {
	i := strings.LastIndexByte(s, ':')
	if i < 0 {
		return binlogPos{}, fmt.Errorf("invalid binary log position %q", s)
	}
	n, err := strconv.ParseUint(s[i+1:], 10, 32)
	if err != nil {
		return binlogPos{}, fmt.Errorf("invalid binary log position %q", s)
	}
	return binlogPos{s[:i], uint32(n)}, nil
}

func (p binlogPos) String() string { return p.file + ":" + strconv.FormatUint(uint64(p.pos), 10) }

// cmp orders positions; log files are numbered with a fixed width.
func (p binlogPos) cmp(q binlogPos) int {
	if c := strings.Compare(p.file, q.file); c != 0 {
		return c
	}
	switch {
	case p.pos < q.pos:
		return -1
	case p.pos > q.pos:
		return 1
	}
	return 0
}

func (f *binlogFeed) position(ctx context.Context) (string, error) {
	var rows *sql.Rows
	var err error
	for _, q := range []string{"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"} {
		if rows, err = f.src.conn.QueryContext(ctx, q); err == nil {
			break
		}
	}
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", err
		}
		return "", errors.New("the server reports no binary log position; is log_bin on?")
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return "", err
	}
	file, _ := toText(vals[0])
	pos, err := toInt(vals[1])
	if err != nil {
		return "", err
	}
	return binlogPos{file, uint32(pos)}.String(), nil
}

func (f *binlogFeed) start(ctx context.Context) (string, error) { return f.position(ctx) }

func (f *binlogFeed) check(ctx context.Context, _ string, _ func(*table) bool) []string {
	pos, err := f.position(ctx)
	if err != nil {
		return []string{"read the binary log position (needs REPLICATION CLIENT): " + err.Error()}
	}
	p, err := parseBinlogPos(pos)
	if err != nil {
		return []string{err.Error()}
	}
	syncer := replication.NewBinlogSyncer(f.cfg)
	defer syncer.Close()
	stream, err := syncer.StartSync(gomysql.Position{Name: p.file, Pos: p.pos})
	if err == nil {
		evCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = stream.GetEvent(evCtx)
		cancel()
	}
	if err != nil {
		return []string{"read the binary log as a replica (needs REPLICATION SLAVE): " + err.Error()}
	}
	return nil
}

func (f *binlogFeed) marker(ctx context.Context) (string, error) { return f.position(ctx) }

func (f *binlogFeed) read(ctx context.Context, from, until string, batch int, apply func(changeBatch) error) error {
	cur, err := parseBinlogPos(from)
	if err != nil {
		return err
	}
	var end binlogPos
	if until != "" {
		if end, err = parseBinlogPos(until); err != nil {
			return err
		}
		if cur.cmp(end) >= 0 {
			return nil
		}
	}
	syncer := replication.NewBinlogSyncer(f.cfg)
	defer syncer.Close()
	stream, err := syncer.StartSync(gomysql.Position{Name: cur.file, Pos: cur.pos})
	if err != nil {
		return err
	}
	b := newBatcher(from, batch, apply)
	for {
		evCtx, cancel := ctx, context.CancelFunc(func() {})
		if b.dirty() {
			evCtx, cancel = context.WithTimeout(ctx, idleWait)
		}
		ev, err := stream.GetEvent(evCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				if err := b.flush(); err != nil {
					return err
				}
				continue
			}
			return err
		}
		atBoundary := false
		switch e := ev.Event.(type) {
		case *replication.RotateEvent:
			cur = binlogPos{string(e.NextLogName), uint32(e.Position)}
			atBoundary = true
		case *replication.RowsEvent:
			bt := f.tables[string(e.Table.Schema)+"\x00"+string(e.Table.Table)]
			if bt == nil {
				break
			}
			if n := int(e.ColumnCount); n != len(bt.t.sourceCols()) {
				// A row from before columns were added, read again after a
				// restart, has fewer; its key is where it was.
				if err := reshaped(ctx, f.src, f.cross, []*table{bt.t}, "its definition changed"); err != nil {
					return err
				}
				if n > len(bt.t.sourceCols()) || slices.Max(bt.keyIdx) >= n {
					return fmt.Errorf("%s now has %d columns on the source, not %d; copy it again", bt.t.name, e.ColumnCount, len(bt.t.sourceCols()))
				}
			}
			for _, row := range e.Rows {
				key := make([]any, len(bt.keyIdx))
				for i, c := range bt.keyIdx {
					if key[i], err = bt.keyFix[i](row[c]); err != nil {
						return fmt.Errorf("%s: %w", bt.t.name, err)
					}
				}
				b.add(change{t: bt.t, key: key})
			}
		case *replication.XIDEvent:
			atBoundary = true
		case *replication.QueryEvent:
			q := strings.TrimSpace(string(e.Query))
			if strings.EqualFold(q, "BEGIN") {
				break
			}
			atBoundary = true
			if strings.EqualFold(q, "COMMIT") {
				break
			}
			if schema, name, ok := parseTruncate(q); ok {
				if schema == "" {
					schema = string(e.Schema)
				}
				if bt := f.tables[schema+"\x00"+name]; bt != nil {
					b.add(change{t: bt.t})
					break
				}
			}
			var tables []*table
			for _, bt := range f.tables {
				tables = append(tables, bt.t)
				if replacesTable(q, string(e.Schema), bt.db, bt.t.name) {
					return lostCapture(bt.t)
				}
			}
			if err := reshaped(ctx, f.src, f.cross, tables, abbrev(q)); err != nil {
				return err
			}
		}
		if _, rotate := ev.Event.(*replication.RotateEvent); !rotate && ev.Header.LogPos > 0 {
			cur.pos = ev.Header.LogPos
		}
		if !atBoundary {
			continue
		}
		if err := b.commit(cur.String()); err != nil {
			return err
		}
		if until != "" && cur.cmp(end) >= 0 {
			return b.flush()
		}
	}
}

// replacesTable says a DROP, CREATE or RENAME TABLE statement, run with
// schema as the current database, names the table db.name, which the row
// events alone would not show.
func replacesTable(q, schema, db, name string) bool {
	f := strings.Fields(strings.ToUpper(q))
	if len(f) < 3 || !slices.Contains(f[1:3], "TABLE") && f[1] != "TABLES" {
		return false
	}
	switch f[0] {
	case "DROP", "CREATE", "RENAME":
	default:
		return false
	}
	for _, w := range strings.FieldsFunc(q, func(r rune) bool { return strings.ContainsRune(" ,(;\n\t", r) }) {
		s, n, ok := strings.Cut(w, ".")
		if !ok {
			s, n = schema, w
		}
		if strings.Trim(s, "`") == db && strings.Trim(n, "`") == name {
			return true
		}
	}
	return false
}

// parseTruncate reads the table of a TRUNCATE [TABLE] [schema.]name
// statement.
func parseTruncate(q string) (schema, name string, ok bool) {
	fields := strings.Fields(q)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "TRUNCATE") {
		return "", "", false
	}
	ref := fields[1]
	if strings.EqualFold(ref, "TABLE") {
		if len(fields) < 3 {
			return "", "", false
		}
		ref = fields[2]
	}
	ref = strings.TrimSuffix(ref, ";")
	parts := strings.SplitN(ref, ".", 2)
	for i, p := range parts {
		parts[i] = strings.ReplaceAll(strings.Trim(p, "`"), "``", "`")
	}
	if len(parts) == 2 {
		return parts[0], parts[1], true
	}
	return "", parts[0], true
}

func (f *binlogFeed) committed(context.Context, string) error { return nil }

func (f *binlogFeed) close() error { return nil }
