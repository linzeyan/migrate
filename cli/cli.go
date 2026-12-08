// Package cli is the migrate command line. cmd/migrate wraps it; a project
// that embeds its migrations can build its own binary the same way:
//
//	//go:embed migrations/*.sql
//	var files embed.FS
//
//	func main() {
//		sub, _ := fs.Sub(files, "migrations")
//		os.Exit(cli.Main(cli.Options{FS: sub}))
//	}
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/diff"
)

// Options customizes the command line.
type Options struct {
	// FS, when set, is the source of migrations instead of --dir. The make
	// command still writes new files to --dir.
	FS fs.FS
	// Go adds migrations written in Go; see migrate.GoMigration.
	Go []migrate.GoMigration
}

// Version is printed by the version command; release builds set it with
// -ldflags "-X github.com/linzeyan/migrate/cli.Version=v1.2.3".
var Version = ""

const usage = `migrate — versioned SQL migrations

Usage:
  migrate <command> [flags]

Commands:
  make <name>     create <dir>/<timestamp>_<name>.sql
  diff <name>     write a migration that reaches a desired schema
                    --schema FILE   desired schema as plain SQL, or
                    --to URL        desired schema from a live database
                    --dev-url URL   empty scratch database of the same engine;
                                    default $DEV_DATABASE_URL, not needed for SQLite
                  postgres, mysql/mariadb and sqlite only
  up              apply pending migrations          [--step N]
  status          list applied, pending and missing migrations
  rollback        revert the last batch              [--step N]
  redo            revert and re-apply the last migration
  reset           revert every migration             --force
  refresh         reset, then apply everything       --force
  fresh           drop all tables, then apply all    --force
  validate        fail if an applied file changed or is missing
  version         print the version

Flags (every command):
  --database URL  database URL; default $DATABASE_URL
                  postgres://user:pass@host:5432/db?sslmode=disable
                  mysql://user:pass@host:3306/db  (MySQL and MariaDB)
                  sqlserver://user:pass@host:1433?database=db
                  sqlite:///absolute/path.db, sqlite://relative.db
  --dir DIR       migrations directory; default $MIGRATIONS_DIR or "migrations"
  --table NAME    history table; default $MIGRATIONS_TABLE or "schema_migrations"
`

// Main runs the command line with os.Args and returns the exit code.
func Main(opts Options) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return Run(ctx, opts, os.Args[1:], os.Stdout, os.Stderr)
}

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

// Run executes one command. Exit codes: 0 success, 1 failure, 2 usage error.
func Run(ctx context.Context, opts Options, args []string, stdout, stderr io.Writer) int {
	err := run(ctx, opts, args, stdout)
	if err == nil {
		return 0
	}
	if ue, ok := errors.AsType[usageError](err); ok {
		fmt.Fprintf(stderr, "migrate: %s\nRun 'migrate help' for usage.\n", ue.msg)
		return 2
	}
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "migrate: %v\n", err)
	return 1
}

type globals struct {
	database, dir, table string
	step                 int
	force                bool
	schema, to, devURL   string
}

func run(ctx context.Context, opts Options, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return usageError{"no command given"}
	}
	cmd, args := args[0], args[1:]
	switch cmd {
	case "-h", "--help", "help":
		return flag.ErrHelp
	case "version":
		fmt.Fprintln(stdout, version())
		return nil
	}

	g := globals{
		database: os.Getenv("DATABASE_URL"),
		dir:      envOr("MIGRATIONS_DIR", "migrations"),
		table:    os.Getenv("MIGRATIONS_TABLE"),
	}
	fset := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fset.SetOutput(io.Discard)
	fset.StringVar(&g.database, "database", g.database, "")
	fset.StringVar(&g.dir, "dir", g.dir, "")
	fset.StringVar(&g.table, "table", g.table, "")
	switch cmd {
	case "up", "rollback":
		fset.IntVar(&g.step, "step", 0, "")
	case "reset", "refresh", "fresh":
		fset.BoolVar(&g.force, "force", false, "")
	case "diff":
		fset.StringVar(&g.schema, "schema", "", "")
		fset.StringVar(&g.to, "to", "", "")
		fset.StringVar(&g.devURL, "dev-url", os.Getenv("DEV_DATABASE_URL"), "")
	}
	var rest []string
	for {
		if err := fset.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return err
			}
			return usageError{err.Error()}
		}
		args = fset.Args()
		if len(args) == 0 {
			break
		}
		rest = append(rest, args[0])
		args = args[1:]
	}

	if g.step < 0 {
		return usageError{"--step must be positive"}
	}
	if cmd == "make" {
		if len(rest) != 1 {
			return usageError{"make needs exactly one name, e.g. migrate make create_users"}
		}
		path, err := makeFile(g.dir, rest[0], template, time.Now())
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "created %s\n", path)
		return nil
	}
	if cmd == "diff" {
		if len(rest) != 1 {
			return usageError{"diff needs exactly one name, e.g. migrate diff add_avatar --schema schema.sql"}
		}
		return runDiff(ctx, opts, g, rest[0], stdout)
	}
	if len(rest) > 0 {
		return usageError{fmt.Sprintf("unexpected argument %q", rest[0])}
	}

	var action func(*migrate.Migrator) error
	switch cmd {
	case "up":
		action = results(stdout, "nothing to migrate", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Up(ctx, g.step) })
	case "rollback":
		action = results(stdout, "nothing to roll back", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Rollback(ctx, g.step) })
	case "redo":
		action = results(stdout, "nothing to redo", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Redo(ctx) })
	case "reset", "refresh", "fresh":
		if !g.force {
			return usageError{cmd + " destroys data; rerun with --force"}
		}
		f := map[string]func(*migrate.Migrator) ([]migrate.Result, error){
			"reset":   func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Reset(ctx) },
			"refresh": func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Refresh(ctx) },
			"fresh":   func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Fresh(ctx) },
		}[cmd]
		action = results(stdout, "nothing to do", f)
	case "status":
		action = func(m *migrate.Migrator) error { return printStatus(ctx, m, stdout) }
	case "validate":
		action = func(m *migrate.Migrator) error { return validate(ctx, m, stdout) }
	default:
		return usageError{fmt.Sprintf("unknown command %q", cmd)}
	}

	if g.database == "" {
		return usageError{"no database: pass --database or set DATABASE_URL"}
	}
	db, dialect, err := dburl.Open(g.database)
	if err != nil {
		return err
	}
	defer db.Close()
	src, err := source(opts, g)
	if err != nil {
		return err
	}
	logTo := stdout
	if cmd == "status" || cmd == "validate" {
		logTo = nil
	}
	m, err := migrate.New(db, dialect, src, migrate.Config{Table: g.table, Log: logTo, Go: opts.Go})
	if err != nil {
		return err
	}
	return action(m)
}

func results(stdout io.Writer, empty string, f func(*migrate.Migrator) ([]migrate.Result, error)) func(*migrate.Migrator) error {
	return func(m *migrate.Migrator) error {
		res, err := f(m)
		if err == nil && len(res) == 0 {
			fmt.Fprintln(stdout, empty)
		}
		return err
	}
}

func source(opts Options, g globals) (fs.FS, error) {
	if opts.FS != nil {
		return opts.FS, nil
	}
	st, err := os.Stat(g.dir)
	if err == nil && st.IsDir() {
		return os.DirFS(g.dir), nil
	}
	if len(opts.Go) > 0 && os.IsNotExist(err) {
		return nil, nil
	}
	if err == nil {
		err = fmt.Errorf("%s is not a directory", g.dir)
	}
	return nil, fmt.Errorf("migrations directory: %w", err)
}

func runDiff(ctx context.Context, opts Options, g globals, name string, stdout io.Writer) error {
	if (g.schema == "") == (g.to == "") {
		return usageError{"diff needs exactly one of --schema FILE or --to URL"}
	}
	dialectURL := g.devURL
	for _, u := range []string{g.to, g.database} {
		if dialectURL == "" && strings.HasPrefix(u, "sqlite") {
			dialectURL = u
		}
	}
	if dialectURL == "" {
		return usageError{"diff needs --dev-url (or $DEV_DATABASE_URL): an empty database of the same engine; only SQLite can do without"}
	}
	devDB, dialect, err := dburl.Open(dialectURL)
	if err != nil {
		return err
	}
	defer devDB.Close()

	var target diff.Target
	if g.schema != "" {
		b, err := os.ReadFile(g.schema)
		if err != nil {
			return err
		}
		target = diff.FromSQL(string(b))
	} else {
		toDB, toDialect, err := dburl.Open(g.to)
		if err != nil {
			return err
		}
		defer toDB.Close()
		if toDialect != dialect {
			return usageError{fmt.Sprintf("--to is %s but --dev-url is %s", toDialect.Name(), dialect.Name())}
		}
		target = diff.FromDB(toDB)
	}

	src, err := source(opts, g)
	if err != nil {
		return err
	}
	m, err := migrate.New(nil, dialect, src, migrate.Config{Table: g.table, Go: opts.Go})
	if err != nil {
		return err
	}
	plan, err := diff.Generate(ctx, diff.Options{Dialect: dialect, Dev: devDB, Migrations: m.Migrations(), Table: g.table}, target)
	if err != nil {
		return err
	}
	for _, w := range plan.Warnings {
		fmt.Fprintln(stdout, "warning: "+w)
	}
	if plan.Empty() {
		fmt.Fprintln(stdout, "tables are up to date; no migration written")
		return nil
	}
	path, err := makeFile(g.dir, name, plan.File(), time.Now())
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "created %s\n", path)
	return nil
}

var nameCleanRe = regexp.MustCompile(`[^a-z0-9]+`)

const template = `-- +migrate Up


-- +migrate Down

`

func makeFile(dir, name, content string, now time.Time) (string, error) {
	clean := strings.Trim(nameCleanRe.ReplaceAllString(strings.ToLower(name), "_"), "_")
	if clean == "" {
		return "", usageError{fmt.Sprintf("migration name %q has no letters or digits", name)}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	version := migrate.TimestampVersion(now)
	if existing, err := migrate.Load(os.DirFS(dir), migrate.SQLite); err == nil && len(existing) > 0 {
		version = max(version, existing[len(existing)-1].Version+1)
	}
	path := filepath.Join(dir, fmt.Sprintf("%d_%s.sql", version, clean))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(content); err != nil {
		f.Close()
		return "", err
	}
	return path, f.Close()
}

func printStatus(ctx context.Context, m *migrate.Migrator, w io.Writer) error {
	rows, err := m.Status(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Fprintln(w, "no migrations")
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "VERSION\tNAME\tSTATE\tBATCH\tAPPLIED AT")
	counts := map[string]int{}
	for _, r := range rows {
		state := string(r.State)
		switch {
		case r.Modified:
			state += " (modified)"
		case r.OutOfOrder:
			state += " (out of order)"
		}
		counts[string(r.State)]++
		batch, at := "", ""
		if r.State != migrate.Pending {
			batch = fmt.Sprint(r.Batch)
			at = r.AppliedAt.Local().Format("2006-01-02 15:04:05")
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", r.Version, r.Name, state, batch, at)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(w, "\n%d applied, %d pending", counts["applied"], counts["pending"])
	if n := counts["missing"]; n > 0 {
		fmt.Fprintf(w, ", %d missing", n)
	}
	fmt.Fprintln(w)
	return nil
}

func validate(ctx context.Context, m *migrate.Migrator, w io.Writer) error {
	rows, err := m.Status(ctx)
	if err != nil {
		return err
	}
	var problems int
	for _, r := range rows {
		switch {
		case r.State == migrate.Missing:
			fmt.Fprintf(w, "missing   %d_%s: applied in batch %d but the file is gone\n", r.Version, r.Name, r.Batch)
		case r.Modified:
			fmt.Fprintf(w, "modified  %d_%s: file changed after it was applied\n", r.Version, r.Name)
		default:
			continue
		}
		problems++
	}
	if problems > 0 {
		return fmt.Errorf("%d problem(s) found", problems)
	}
	fmt.Fprintln(w, "ok")
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func version() string {
	if Version != "" {
		return Version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "dev"
}
