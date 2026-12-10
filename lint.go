package migrate

import (
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Severity says whether a Problem stops a run.
type Severity string

const (
	// SeverityError marks a statement that would fail or break the
	// migration's transaction; Up, Rollback and the commands built on them
	// refuse to run while one is found.
	SeverityError Severity = "error"
	// SeverityWarning marks something that runs but is likely a mistake.
	SeverityWarning Severity = "warning"
)

// Problem is one finding of Lint.
type Problem struct {
	// Source is the file name, or "go" for a Go migration.
	Source string
	// Line is the 1-based line in the file; 0 when the problem is about a
	// statement or the whole file.
	Line int
	// Direction and Statement (1-based) locate the statement; both are zero
	// values for a problem about the whole file.
	Direction Direction
	Statement int
	Severity  Severity
	Message   string
}

func (p Problem) String() string {
	at := p.Source
	switch {
	case p.Line > 0:
		at += ":" + strconv.Itoa(p.Line)
	case p.Statement > 0:
		at += fmt.Sprintf(": %s statement %d", p.Direction, p.Statement)
	case p.Direction != "":
		at += ": " + string(p.Direction)
	}
	return fmt.Sprintf("%s: %s: %s", at, p.Severity, p.Message)
}

// LintError is returned when the migrations about to run have problems of
// SeverityError. Nothing was run.
type LintError struct {
	Problems []Problem
}

func (e *LintError) Error() string {
	lines := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		lines[i] = "  " + p.String()
	}
	return "migrations not run, fix these first:\n" + strings.Join(lines, "\n")
}

// LintFS checks every *.sql file in the root of fsys for dialect d without
// stopping at the first problem: file names, duplicate versions, files
// that do not parse, missing Down sections, and the statement checks of
// Lint. It reads no database.
//
//	problems, err := migrate.LintFS(os.DirFS("migrations"), migrate.Postgres)
func LintFS(fsys fs.FS, d Dialect) ([]Problem, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	var out []Problem
	seen := map[int64]string{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		fileErr := func(msg string) { out = append(out, Problem{Source: e.Name(), Severity: SeverityError, Message: msg}) }
		version, name, err := parseFileName(e.Name())
		if err != nil {
			fileErr(err.Error())
			continue
		}
		if prev, dup := seen[version]; dup {
			fileErr(fmt.Sprintf("version %d is also used by %s", version, prev))
		}
		seen[version] = e.Name()
		data, err := fs.ReadFile(fsys, path.Join(".", e.Name()))
		if err != nil {
			return nil, err
		}
		mig, err := Parse(string(data), d)
		if err != nil {
			p := Problem{Source: e.Name(), Severity: SeverityError, Message: err.Error()}
			if m := lineErrRe.FindStringSubmatch(err.Error()); m != nil {
				p.Line, _ = strconv.Atoi(m[1])
				p.Message = m[2]
			}
			out = append(out, p)
			continue
		}
		mig.Version, mig.Name, mig.Source = version, name, e.Name()
		if mig.Down == nil {
			out = append(out, Problem{Source: e.Name(), Severity: SeverityWarning,
				Message: `no "-- +migrate Down" section, so it cannot be rolled back`})
		}
		out = append(out, Lint(mig, d)...)
	}
	return out, nil
}

var lineErrRe = regexp.MustCompile(`^line (\d+): (.*)$`)

// Lint checks the statements of both sections of a migration for dialect
// d: unbalanced parentheses and unclosed quotes, client commands such as
// DELIMITER or psql's \ commands that no driver understands, and, in
// sections that run in a transaction, statements that end it or cannot run
// inside one (COMMIT, CREATE INDEX CONCURRENTLY, VACUUM, CREATE DATABASE).
// It is not a SQL parser: a misspelled keyword is found only by the
// database.
func Lint(mig *Migration, d Dialect) []Problem {
	out := lintSection(mig, DirUp, &mig.Up, d)
	if mig.Down != nil {
		out = append(out, lintSection(mig, DirDown, mig.Down, d)...)
	}
	return out
}

func lintSection(mig *Migration, dir Direction, sec *Section, d Dialect) []Problem {
	if sec.Func != nil {
		return nil
	}
	var out []Problem
	add := func(i int, sev Severity, format string, args ...any) {
		out = append(out, Problem{Source: mig.Source, Direction: dir, Statement: i + 1, Severity: sev, Message: fmt.Sprintf(format, args...)})
	}
	if dir == DirUp && len(sec.Statements) == 0 {
		out = append(out, Problem{Source: mig.Source, Direction: dir, Severity: SeverityWarning, Message: "the Up section has no statements"})
	}
	for i, stmt := range sec.Statements {
		code, open := codeOf(stmt, d.Family())
		if open != "" {
			add(i, SeverityError, "%s is not closed", open)
			continue
		}
		if msg := parens(code); msg != "" {
			add(i, SeverityError, "%s", msg)
		}
		words := strings.Fields(strings.ToUpper(code))
		if len(words) == 0 {
			continue
		}
		if msg := clientCommand(stmt, words, d.Family()); msg != "" {
			add(i, SeverityError, "%s", msg)
			continue
		}
		if sec.NoTransaction {
			continue
		}
		flat := strings.Join(words, " ")
		if endsTransaction(words, d.Family()) {
			add(i, SeverityError, "%s ends the transaction the migration runs in; remove it, or mark the section \"-- +migrate NoTransaction\"", strings.TrimSuffix(words[0], ";"))
			continue
		}
		if what := notInTransaction(flat, d); what != "" {
			add(i, SeverityError, "%s cannot run inside a transaction; mark the section \"-- +migrate NoTransaction\"", what)
			continue
		}
		if d.Family() == "sqlite" && foreignKeysRe.MatchString(flat) {
			add(i, SeverityWarning, "PRAGMA foreign_keys does nothing inside a transaction; mark the section \"-- +migrate NoTransaction\"")
		}
	}
	return out
}

// codeOf returns stmt with comments, string literals and quoted names
// replaced by spaces, and what is left open at the end, if anything.
func codeOf(stmt, family string) (code, open string) {
	b := []byte(stmt)
	blank := func(from, to int) {
		for k := from; k < to && k < len(b); k++ {
			if b[k] != '\n' {
				b[k] = ' '
			}
		}
	}
	closer := map[byte]byte{'\'': '\'', '"': '"'}
	switch family {
	case "mysql":
		closer['`'] = '`'
	case "sqlserver":
		closer['['] = ']'
	}
	for i := 0; i < len(b); {
		c := b[i]
		switch {
		case c == '-' && i+1 < len(b) && b[i+1] == '-', c == '#' && family == "mysql":
			j := i
			for j < len(b) && b[j] != '\n' {
				j++
			}
			blank(i, j)
			i = j
		case c == '/' && i+1 < len(b) && b[i+1] == '*':
			end := strings.Index(stmt[i+2:], "*/")
			if end < 0 {
				return string(b), "a /* comment"
			}
			blank(i, i+2+end+2)
			i += 2 + end + 2
		case c == '$' && family == "postgres":
			tag := dollarTagRe.FindString(stmt[i:])
			if tag == "" {
				i++
				continue
			}
			end := strings.Index(stmt[i+len(tag):], tag)
			if end < 0 {
				return string(b), "a " + tag + " quoted body"
			}
			blank(i, i+len(tag)+end+len(tag))
			i += len(tag) + end + len(tag)
		case closer[c] != 0:
			close := closer[c]
			escapes := family == "mysql" && c != '`' || family == "postgres" && c == '\'' && escapePrefix(stmt[:i])
			j := i + 1
			for ; j < len(b); j++ {
				if b[j] == '\\' && escapes {
					j++
					continue
				}
				if b[j] == close {
					if j+1 < len(b) && b[j+1] == close {
						j++
						continue
					}
					break
				}
			}
			if j >= len(b) {
				return string(b), "a " + string(c) + " quote"
			}
			blank(i, j+1)
			b[i] = 'x'
			i = j + 1
		default:
			i++
		}
	}
	return string(b), ""
}

func parens(code string) string {
	depth, line := 0, 1
	for _, c := range code {
		switch c {
		case '\n':
			line++
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return fmt.Sprintf("a ) on its line %d has no matching (", line)
			}
		}
	}
	if depth > 0 {
		return fmt.Sprintf("%d ( without a matching )", depth)
	}
	return ""
}

func clientCommand(stmt string, words []string, family string) string {
	first := strings.TrimSpace(stmt)
	switch {
	case family == "mysql" && words[0] == "DELIMITER":
		return "DELIMITER is a command of the mysql client, not SQL; put the body between \"-- +migrate StatementBegin\" and \"-- +migrate StatementEnd\" instead"
	case family == "postgres" && strings.HasPrefix(first, `\`):
		return fmt.Sprintf("%s is a psql command, not SQL", strings.Fields(first)[0])
	case family == "sqlserver" && strings.HasPrefix(first, ":"):
		return fmt.Sprintf("%s is a sqlcmd command, not SQL", strings.Fields(first)[0])
	}
	return ""
}

// endsTransaction reports a statement that commits, rolls back or starts a
// transaction. SQL Server is left out: there BEGIN TRANSACTION and COMMIT
// nest inside the migration's transaction.
func endsTransaction(words []string, family string) bool {
	if family == "sqlserver" {
		return false
	}
	w := func(i int) string {
		if i < len(words) {
			return strings.TrimSuffix(words[i], ";")
		}
		return ""
	}
	switch w(0) {
	case "BEGIN":
		return slices.Contains([]string{"", "TRANSACTION", "WORK", "DEFERRED", "IMMEDIATE", "EXCLUSIVE", "ISOLATION"}, w(1))
	case "START":
		return w(1) == "TRANSACTION"
	case "COMMIT", "END":
		return slices.Contains([]string{"", "TRANSACTION", "WORK", "AND"}, w(1))
	case "ROLLBACK", "ABORT":
		return w(1) != "TO" && (!slices.Contains([]string{"TRANSACTION", "WORK"}, w(1)) || w(2) != "TO")
	}
	return false
}

var outsideTransaction = map[string][]*regexp.Regexp{
	"postgres": {
		regexp.MustCompile(`^CREATE (UNIQUE )?INDEX CONCURRENTLY\b`),
		regexp.MustCompile(`^DROP INDEX CONCURRENTLY\b`),
		regexp.MustCompile(`^REINDEX\b.*\bCONCURRENTLY\b`),
		regexp.MustCompile(`^VACUUM\b`),
		regexp.MustCompile(`^(CREATE|DROP) (DATABASE|TABLESPACE)\b`),
		regexp.MustCompile(`^ALTER SYSTEM\b`),
	},
	"sqlserver": {
		regexp.MustCompile(`\b(CREATE|ALTER|DROP) DATABASE\b`),
		regexp.MustCompile(`\b(BACKUP|RESTORE) (DATABASE|LOG)\b`),
		regexp.MustCompile(`\b(CREATE|ALTER|DROP) FULLTEXT (CATALOG|INDEX)\b`),
	},
	"sqlite": {
		regexp.MustCompile(`^VACUUM\b`),
	},
}

var foreignKeysRe = regexp.MustCompile(`^PRAGMA (\w+\.)?FOREIGN_KEYS\b`)

var routineRe = regexp.MustCompile(`^(CREATE|ALTER|CREATE OR ALTER) (PROC|PROCEDURE|FUNCTION|TRIGGER)\b`)

func notInTransaction(flat string, d Dialect) string {
	rules := outsideTransaction[d.Name()]
	if d.Family() == "sqlserver" && routineRe.MatchString(flat) {
		return ""
	}
	for _, re := range rules {
		if m := re.FindString(flat); m != "" {
			return strings.TrimSpace(m)
		}
	}
	return ""
}
