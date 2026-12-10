package migrate

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Migration is one versioned change, loaded from a .sql file or built from
// a GoMigration.
type Migration struct {
	// Version is the numeric prefix of the file name, normally a UTC
	// timestamp such as 20261208120000.
	Version int64
	// Name is the part of the file name after the version, without ".sql".
	Name string
	// Source is the file path inside the migrations fs.FS, or "go" for a
	// GoMigration.
	Source string
	// Checksum is the hex SHA-256 of the file with line endings normalized;
	// "go" for a GoMigration, whose changes cannot be detected.
	Checksum string
	// Up holds what migrate up applies.
	Up Section
	// Down holds what rollback applies; nil when the file has no Down
	// section, which makes the migration irreversible.
	Down *Section
}

// Section is the Up or Down half of a migration.
type Section struct {
	// Statements are run one by one; empty for a GoMigration.
	Statements []string
	// Func is the Go function of a GoMigration; nil for SQL files.
	Func Func
	// NoTransaction is set by "-- +migrate NoTransaction" inside the section,
	// or by GoMigration.NoTransaction.
	NoTransaction bool
}

// Execer is what a Go migration gets to run SQL with. Inside a transaction it
// is the transaction; with NoTransaction it is a plain connection. Use the
// database's own placeholder syntax ($1, ?, @p1).
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Func is the body of one direction of a Go migration.
type Func func(ctx context.Context, db Execer) error

// GoMigration is a migration written in Go, for changes SQL alone cannot
// express well, such as backfilling data with application logic. It shares
// the version sequence, batches and history table with .sql files.
//
//	migrate.Config{Go: []migrate.GoMigration{{
//		Version: 20261208130000,
//		Name:    "backfill_slugs",
//		Up: func(ctx context.Context, db migrate.Execer) error {
//			_, err := db.ExecContext(ctx, `UPDATE posts SET slug = lower(title) WHERE slug IS NULL`)
//			return err
//		},
//	}}}
type GoMigration struct {
	Version int64
	Name    string
	// Up is required.
	Up Func
	// Down is optional; nil makes the migration irreversible.
	Down Func
	// NoTransaction runs both directions outside a transaction.
	NoTransaction bool
}

func (g GoMigration) migration() (*Migration, error) {
	if g.Version <= 0 {
		return nil, fmt.Errorf("go migration %q: version must be positive", g.Name)
	}
	if g.Name == "" || strings.ContainsAny(g.Name, "/\\") {
		return nil, fmt.Errorf("go migration %d: invalid name %q", g.Version, g.Name)
	}
	if g.Up == nil {
		return nil, fmt.Errorf("go migration %d_%s: Up is nil", g.Version, g.Name)
	}
	m := &Migration{
		Version: g.Version, Name: g.Name, Source: "go", Checksum: "go",
		Up: Section{Func: g.Up, NoTransaction: g.NoTransaction},
	}
	if g.Down != nil {
		m.Down = &Section{Func: g.Down, NoTransaction: g.NoTransaction}
	}
	return m, nil
}

var fileNameRe = regexp.MustCompile(`^(\d+)_([^/]+)\.sql$`)

const directivePrefix = "-- +migrate "

// Load reads every *.sql file in the root of fsys and parses it.
// Migrations are returned sorted by version.
func Load(fsys fs.FS, d Dialect) ([]*Migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	var out []*Migration
	seen := map[int64]string{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		version, name, err := parseFileName(e.Name())
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		if prev, dup := seen[version]; dup {
			return nil, fmt.Errorf("duplicate version %d: %s and %s", version, prev, e.Name())
		}
		seen[version] = e.Name()
		data, err := fs.ReadFile(fsys, path.Join(".", e.Name()))
		if err != nil {
			return nil, err
		}
		mig, err := Parse(string(data), d)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		mig.Version = version
		mig.Name = name
		mig.Source = e.Name()
		out = append(out, mig)
	}
	slices.SortFunc(out, func(a, b *Migration) int { return cmpInt64(a.Version, b.Version) })
	return out, nil
}

func parseFileName(file string) (int64, string, error) {
	m := fileNameRe.FindStringSubmatch(file)
	if m != nil && (strings.HasSuffix(m[2], ".up") || strings.HasSuffix(m[2], ".down")) {
		return 0, "", errors.New("looks like golang-migrate's .up.sql/.down.sql layout; " +
			"merge each pair into one <version>_<name>.sql with \"-- +migrate Up\" and \"-- +migrate Down\" sections")
	}
	if m == nil {
		return 0, "", errors.New("file name must be <version>_<name>.sql")
	}
	version, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("version: %w", err)
	}
	return version, m[2], nil
}

// Parse parses the contents of one migration file. Version, Name and Source
// are left empty.
func Parse(content string, d Dialect) (*Migration, error) {
	content = strings.TrimPrefix(strings.ReplaceAll(content, "\r\n", "\n"), "\ufeff")
	sum := sha256.Sum256([]byte(content))
	m := &Migration{Checksum: hex.EncodeToString(sum[:])}

	var (
		cur        *Section
		buf        strings.Builder
		hasCode    bool
		inBlock    bool
		sawUp      bool
		statements *[]string
		lex        = lexer{dialect: d.Family()}
	)
	flush := func() {
		s := strings.TrimSpace(buf.String())
		buf.Reset()
		if hasCode && s != "" && statements != nil {
			*statements = append(*statements, s)
		}
		hasCode = false
	}
	unterminated := func(lineNo int) error {
		return fmt.Errorf("line %d: %s is not closed", lineNo, lex.open())
	}

	sc := bufio.NewScanner(strings.NewReader(content))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, directivePrefix) && (inBlock || lex.clean()) {
			dir := strings.TrimSpace(strings.TrimPrefix(trimmed, directivePrefix))
			switch dir {
			case "Up", "Down":
				if inBlock {
					return nil, fmt.Errorf("line %d: %s inside StatementBegin block", lineNo, dir)
				}
				flush()
				if dir == "Up" {
					if sawUp {
						return nil, fmt.Errorf("line %d: second Up section", lineNo)
					}
					if m.Down != nil {
						return nil, fmt.Errorf("line %d: Up must come before Down", lineNo)
					}
					sawUp = true
					cur = &m.Up
				} else {
					if !sawUp {
						return nil, fmt.Errorf("line %d: Down before Up", lineNo)
					}
					if m.Down != nil {
						return nil, fmt.Errorf("line %d: second Down section", lineNo)
					}
					m.Down = &Section{Statements: []string{}}
					cur = m.Down
				}
				statements = &cur.Statements
			case "NoTransaction":
				if cur == nil {
					return nil, fmt.Errorf("line %d: NoTransaction outside a section", lineNo)
				}
				cur.NoTransaction = true
			case "StatementBegin":
				if cur == nil {
					return nil, fmt.Errorf("line %d: StatementBegin outside a section", lineNo)
				}
				if inBlock {
					return nil, fmt.Errorf("line %d: nested StatementBegin", lineNo)
				}
				flush()
				inBlock = true
			case "StatementEnd":
				if !inBlock {
					return nil, fmt.Errorf("line %d: StatementEnd without StatementBegin", lineNo)
				}
				inBlock = false
				flush()
			default:
				return nil, fmt.Errorf("line %d: unknown directive %q", lineNo, dir)
			}
			continue
		}

		if cur == nil {
			if code, _ := lex.line(line); code {
				return nil, fmt.Errorf("line %d: SQL before \"-- +migrate Up\"", lineNo)
			}
			continue
		}
		if inBlock {
			buf.WriteString(line + "\n")
			hasCode = hasCode || trimmed != ""
			continue
		}
		if lex.clean() && d.isBatchSeparator(trimmed) {
			flush()
			continue
		}
		code, ends := lex.line(line)
		buf.WriteString(line + "\n")
		hasCode = hasCode || code
		if ends && d.splitsOnSemicolon() {
			flush()
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if inBlock {
		return nil, errors.New("StatementBegin without StatementEnd")
	}
	if !lex.clean() {
		return nil, unterminated(lineNo)
	}
	flush()
	if !sawUp {
		return nil, errors.New(`missing "-- +migrate Up"`)
	}
	return m, nil
}

type lexer struct {
	dialect string
	quote   byte
	escape  bool
	block   bool
	dollar  string
}

var dollarTagRe = regexp.MustCompile(`^\$([A-Za-z_][A-Za-z0-9_]*)?\$`)

func (l *lexer) clean() bool { return l.quote == 0 && !l.block && l.dollar == "" }

func (l *lexer) open() string {
	switch {
	case l.block:
		return "a /* comment"
	case l.dollar != "":
		return "a " + l.dollar + " quoted body"
	default:
		return "a " + string(l.quote) + " quote"
	}
}

func (l *lexer) line(s string) (code, endsWithSemicolon bool) {
	var last byte
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case l.block:
			if strings.HasPrefix(s[i:], "*/") {
				l.block = false
				i += 2
				continue
			}
			i++
			continue
		case l.dollar != "":
			if strings.HasPrefix(s[i:], l.dollar) {
				i += len(l.dollar)
				l.dollar, last = "", '$'
				continue
			}
			i++
			continue
		case l.quote != 0:
			if c == '\\' && (l.dialect == "mysql" || l.escape) && l.quote != '`' {
				i += 2
				continue
			}
			if c == l.quote {
				l.quote, last = 0, c
			}
			i++
			continue
		}
		if c == ' ' || c == '\t' {
			i++
			continue
		}
		if strings.HasPrefix(s[i:], "--") {
			break
		}
		if strings.HasPrefix(s[i:], "/*") {
			l.block = true
			i += 2
			continue
		}
		code, last = true, c
		switch {
		case c == '\'' || c == '"' || (c == '`' && l.dialect == "mysql"):
			l.quote = c
			l.escape = c == '\'' && l.dialect == "postgres" && escapePrefix(s[:i])
		case c == '$' && l.dialect == "postgres":
			if tag := dollarTagRe.FindString(s[i:]); tag != "" {
				l.dollar = tag
				i += len(tag)
				continue
			}
		}
		i++
	}
	return code, last == ';' && l.clean()
}

func escapePrefix(before string) bool {
	n := len(before)
	if n == 0 || before[n-1] != 'e' && before[n-1] != 'E' {
		return false
	}
	if n == 1 {
		return true
	}
	p := before[n-2]
	word := p == '_' || p == '$' || p >= '0' && p <= '9' || p >= 'a' && p <= 'z' || p >= 'A' && p <= 'Z' || p >= 0x80
	return !word
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// TimestampVersion is the version a new migration created at t gets:
// t in UTC as YYYYMMDDhhmmss.
func TimestampVersion(t time.Time) int64 {
	v, _ := strconv.ParseInt(t.UTC().Format("20060102150405"), 10, 64)
	return v
}
