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
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/datasync"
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
                  every engine except SQL Server
  up              apply pending migrations          [--step N] [--dry-run]
  status          list applied, pending and missing migrations
  rollback        revert the last batch              [--step N] [--dry-run]
                    --dry-run       print the SQL instead of running it
  script          print the SQL that applies migrations, for a DBA to run
                    --from V        start after version V (default: the first)
                    --to V          stop at version V (default: the last)
                    --dialect NAME  postgres, cockroachdb, mysql, mariadb, tidb,
                                    sqlserver or sqlite; default from --database
  redo            revert and re-apply the last migration
  reset           revert every migration             --force
  refresh         reset, then apply everything       --force
  fresh           drop all tables, then apply all    --force
  validate        fail if an applied file changed or is missing
  lint            check every migration file without a database: file
                  names, directives, unclosed quotes, unbalanced parentheses,
                  client commands, and statements that end or cannot run in
                  the migration's transaction; exits 1 on errors
                    --dialect NAME  as for script; default from --database
                  up, rollback, redo, refresh, fresh and script run the same
                  checks on the migrations they are about to run first
  sync            copy tables from --source to --target, creating them, then
                  apply the source's changes as they happen (MySQL and MariaDB
                  binary log, PostgreSQL logical replication, SQL Server change
                  data capture, SQLite triggers) until interrupted
                    --source URL    default $SYNC_SOURCE_URL
                    --target URL    default $SYNC_TARGET_URL; also
                                    elasticsearch://, opensearch://, mongodb://
                                    (one index or collection per table, never
                                    synced back)
                    --tables a,b    default every table with a primary key;
                                    patterns such as 'order_*' work too
                    --exclude a,b   leave out these tables or patterns
                    --schemas a,b   sync these schemas of a PostgreSQL, MySQL or
                                    SQL Server source in one job, into the
                                    schema or database of the same name
                                    (created when missing), or on SQLite and
                                    document stores into tables named
                                    SCHEMA_TABLE; name tables SCHEMA.TABLE in
                                    --tables and the rules, or TABLE for
                                    every schema's table of that name
                    --job NAME      checkpoint name; default "default"
                    --batch N       rows per page; default 1000
                    --type T.C=TYPE give column C of table T this target type,
                                    e.g. --type users.age=bigint; repeatable.
                                    A field type on Elasticsearch and OpenSearch,
                                    string on MongoDB.
                                    Refused when a value would not survive it
                    --names STYLE   keep (default): names and case as the source has
                                    them; convention: snake_case, PascalCase on
                                    SQL Server, camelCase on MongoDB
                    --rename T=NAME, --rename T.C=NAME
                                    name table T or its column C on the target;
                                    repeatable, wins over --names
                    --columns T=a,b copy only these columns of table T (with
                                    its primary key); repeatable
                    --where T=COND  copy only the rows of table T matching COND,
                                    in the source's SQL; a row that stops
                                    matching is deleted from the target
                    --add T.C:TYPE=EXPR
                                    add column C to table T, computed by the
                                    source: TYPE and EXPR in the source's SQL,
                                    e.g. --add "orders.region:varchar(10)='eu'"
                    --target-where T=COND
                                    overwrite or delete a row of table T on a SQL
                                    target only when the target's row matches
                                    COND, in the target's SQL; new rows are
                                    always written
                    --target-add T.C[:TYPE]=EXPR
                                    set column C of table T on a SQL target to
                                    EXPR, in the target's SQL, each time a row
                                    is written; TYPE creates the column
                    --on-delete T=keep|ASSIGNMENTS
                                    what a row deleted on the source does: keep
                                    leaves it; "deleted_at = now()" marks it
                    --once          stop once the target has caught up
                    --copy-only     copy the tables and exit, without reading
                                    the source's changes
                    --indexes       also create the source's other indexes and
                                    unique constraints the target tables lack
                  an interrupted run continues where it stopped
  sync status     show how far a job got on --target
  sync check      run every check sync runs before writing (URLs, tables,
                  rules, names, types, values that would not fit, the
                  columns of target tables that exist, and without
                  --copy-only the change log's settings and privileges),
                  and write nothing
  sync verify     compare the source with the target row by row, or with
                  its documents, with the job's rules; exits 1 and lists
                  examples when they differ
  sync drop       forget a job's checkpoint so the next sync starts over;
                  with --source, also remove the slot, capture or triggers
                  sync added there
  version         print the version

Flags (every command):
  --config FILE   settings file; default $MIGRATE_CONFIG, or migrate.toml
                  when it exists. A flag beats its environment variable,
                  which beats the file
  --env NAME      apply the file's [env.NAME]; default $MIGRATE_ENV
  --database URL  database URL; default $DATABASE_URL
                  postgres://user:pass@host:5432/db?sslmode=disable
                  mysql://user:pass@host:3306/db  (MySQL and MariaDB)
                  cockroachdb://…, tidb://…       (as postgres://, mysql://)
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
	force, dryRun        bool
	schema, to, devURL   string
	from, upTo           int64
	dialect              string
	source, target, job  string
	tables, names        string
	exclude, schemas     string
	batch                int
	once, copyOnly       bool
	indexes              bool
	types                map[string]string
	rename, where        map[string]string
	targetWhere, onDel   map[string]string
	columns              map[string][]string
	add, targetAdd       map[string]datasync.Computed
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

	g := globals{dir: "migrations"}
	var configPath, env string
	fset := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fset.SetOutput(io.Discard)
	fset.StringVar(&configPath, "config", "", "")
	fset.StringVar(&env, "env", "", "")
	fset.StringVar(&g.database, "database", "", "")
	fset.StringVar(&g.dir, "dir", g.dir, "")
	fset.StringVar(&g.table, "table", "", "")
	switch cmd {
	case "up", "rollback":
		fset.IntVar(&g.step, "step", 0, "")
		fset.BoolVar(&g.dryRun, "dry-run", false, "")
	case "script":
		fset.Int64Var(&g.from, "from", 0, "")
		fset.Int64Var(&g.upTo, "to", 0, "")
		fset.StringVar(&g.dialect, "dialect", "", "")
	case "lint":
		fset.StringVar(&g.dialect, "dialect", "", "")
	case "reset", "refresh", "fresh":
		fset.BoolVar(&g.force, "force", false, "")
	case "sync":
		fset.StringVar(&g.source, "source", "", "")
		fset.StringVar(&g.target, "target", "", "")
		fset.StringVar(&g.tables, "tables", "", "")
		fset.StringVar(&g.exclude, "exclude", "", "")
		fset.StringVar(&g.schemas, "schemas", "", "")
		fset.StringVar(&g.job, "job", datasync.DefaultJob, "")
		fset.IntVar(&g.batch, "batch", datasync.DefaultBatch, "")
		fset.BoolVar(&g.once, "once", false, "")
		fset.BoolVar(&g.copyOnly, "copy-only", false, "")
		fset.BoolVar(&g.indexes, "indexes", false, "")
		fset.StringVar(&g.names, "names", "keep", "")
		g.types = map[string]string{}
		fset.Func("type", "", func(s string) error {
			col, typ, ok := strings.Cut(s, "=")
			if !ok || !strings.Contains(col, ".") || typ == "" {
				return fmt.Errorf("--type wants table.column=TYPE, got %q", s)
			}
			g.types[col] = typ
			return nil
		})
		g.rename, g.where, g.columns, g.add = map[string]string{}, map[string]string{}, map[string][]string{}, map[string]datasync.Computed{}
		g.targetWhere, g.onDel, g.targetAdd = map[string]string{}, map[string]string{}, map[string]datasync.Computed{}
		tableRule := func(name string, dst map[string]string) {
			fset.Func(name, "", func(s string) error {
				tbl, v, ok := strings.Cut(s, "=")
				if !ok || tbl == "" || v == "" {
					return fmt.Errorf("--%s wants table=VALUE, got %q", name, s)
				}
				dst[tbl] = v
				return nil
			})
		}
		tableRule("target-where", g.targetWhere)
		tableRule("on-delete", g.onDel)
		fset.Func("target-add", "", func(s string) error {
			head, expr, ok := strings.Cut(s, "=")
			col, typ, _ := strings.Cut(head, ":")
			if !ok || !strings.Contains(col, ".") || expr == "" {
				return fmt.Errorf("--target-add wants table.column[:TYPE]=EXPRESSION, got %q", s)
			}
			g.targetAdd[col] = datasync.Computed{Type: typ, Expr: expr}
			return nil
		})
		fset.Func("rename", "", func(s string) error {
			from, to, ok := strings.Cut(s, "=")
			if !ok || from == "" || to == "" {
				return fmt.Errorf("--rename wants table=NAME or table.column=NAME, got %q", s)
			}
			g.rename[from] = to
			return nil
		})
		fset.Func("columns", "", func(s string) error {
			tbl, cols, ok := strings.Cut(s, "=")
			if !ok || tbl == "" || cols == "" {
				return fmt.Errorf("--columns wants table=a,b,c, got %q", s)
			}
			g.columns[tbl] = splitList(cols)
			return nil
		})
		fset.Func("where", "", func(s string) error {
			tbl, cond, ok := strings.Cut(s, "=")
			if !ok || tbl == "" || cond == "" {
				return fmt.Errorf("--where wants table=CONDITION, got %q", s)
			}
			g.where[tbl] = cond
			return nil
		})
		fset.Func("add", "", func(s string) error {
			head, expr, ok := strings.Cut(s, "=")
			col, typ, typed := strings.Cut(head, ":")
			if !ok || !typed || !strings.Contains(col, ".") || typ == "" || expr == "" {
				return fmt.Errorf("--add wants table.column:TYPE=EXPRESSION, got %q", s)
			}
			g.add[col] = datasync.Computed{Type: typ, Expr: expr}
			return nil
		})
	case "diff":
		fset.StringVar(&g.schema, "schema", "", "")
		fset.StringVar(&g.to, "to", "", "")
		fset.StringVar(&g.devURL, "dev-url", "", "")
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
	set := map[string]bool{}
	fset.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if err := applyConfig(&g, set, configPath, env); err != nil {
		return err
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
	if cmd == "sync" {
		return runSync(ctx, g, rest, stdout)
	}
	if len(rest) > 0 {
		return usageError{fmt.Sprintf("unexpected argument %q", rest[0])}
	}
	if cmd == "script" {
		return runScript(opts, g, stdout)
	}
	if cmd == "lint" {
		return runLint(opts, g, stdout)
	}

	var action func(*migrate.Migrator) error
	switch {
	case cmd == "up" && g.dryRun:
		action = dryRun(stdout, migrate.DirUp, func(m *migrate.Migrator) ([]*migrate.Migration, error) { return m.PlanUp(ctx, g.step) })
	case cmd == "rollback" && g.dryRun:
		action = dryRun(stdout, migrate.DirDown, func(m *migrate.Migrator) ([]*migrate.Migration, error) { return m.PlanRollback(ctx, g.step) })
	}
	switch {
	case action != nil:
	case cmd == "up":
		action = results(stdout, "nothing to migrate", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Up(ctx, g.step) })
	case cmd == "rollback":
		action = results(stdout, "nothing to roll back", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Rollback(ctx, g.step) })
	case cmd == "redo":
		action = results(stdout, "nothing to redo", func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Redo(ctx) })
	case cmd == "reset" || cmd == "refresh" || cmd == "fresh":
		if !g.force {
			return usageError{cmd + " destroys data; rerun with --force"}
		}
		f := map[string]func(*migrate.Migrator) ([]migrate.Result, error){
			"reset":   func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Reset(ctx) },
			"refresh": func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Refresh(ctx) },
			"fresh":   func(m *migrate.Migrator) ([]migrate.Result, error) { return m.Fresh(ctx) },
		}[cmd]
		action = results(stdout, "nothing to do", f)
	case cmd == "status":
		action = func(m *migrate.Migrator) error { return printStatus(ctx, m, stdout) }
	case cmd == "validate":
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
	if cmd == "status" || cmd == "validate" || g.dryRun {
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

func dryRun(stdout io.Writer, dir migrate.Direction, plan func(*migrate.Migrator) ([]*migrate.Migration, error)) func(*migrate.Migrator) error {
	return func(m *migrate.Migrator) error {
		migs, err := plan(m)
		if err != nil {
			return err
		}
		if len(migs) == 0 {
			fmt.Fprintln(stdout, "-- nothing to do")
			return nil
		}
		return m.WriteScript(stdout, migs, dir)
	}
}

// offlineDialect is the dialect --dialect names, or else the scheme of
// --database, for commands that read no database.
func offlineDialect(g globals, cmd string) (migrate.Dialect, error) {
	name := g.database
	if g.dialect != "" {
		name = g.dialect + "://"
	}
	if name == "" {
		return nil, usageError{cmd + " needs --dialect NAME or a database URL to know which SQL it is"}
	}
	d, err := dburl.Dialect(name)
	if err != nil {
		return nil, usageError{err.Error()}
	}
	return d, nil
}

func runLint(opts Options, g globals, stdout io.Writer) error {
	dialect, err := offlineDialect(g, "lint")
	if err != nil {
		return err
	}
	var problems []migrate.Problem
	if opts.FS != nil {
		problems, err = migrate.LintFS(opts.FS, dialect)
	} else {
		problems, err = migrate.LintFS(os.DirFS(g.dir), dialect)
	}
	if err != nil {
		return err
	}
	errs := 0
	for _, p := range problems {
		fmt.Fprintln(stdout, p)
		if p.Severity == migrate.SeverityError {
			errs++
		}
	}
	plural := func(n int, w string) string {
		if n == 1 {
			return "1 " + w
		}
		return fmt.Sprintf("%d %ss", n, w)
	}
	summary := fmt.Sprintf("%s, %s", plural(errs, "error"), plural(len(problems)-errs, "warning"))
	if errs > 0 {
		return errors.New(summary)
	}
	fmt.Fprintln(stdout, summary)
	return nil
}

func runScript(opts Options, g globals, stdout io.Writer) error {
	dialect, err := offlineDialect(g, "script")
	if err != nil {
		return err
	}
	if g.upTo != 0 && g.upTo <= g.from {
		return usageError{"--to must be after --from"}
	}
	src, err := source(opts, g)
	if err != nil {
		return err
	}
	m, err := migrate.New(nil, dialect, src, migrate.Config{Table: g.table, Go: opts.Go})
	if err != nil {
		return err
	}
	var migs []*migrate.Migration
	for _, mig := range m.Migrations() {
		if mig.Version <= g.from || (g.upTo != 0 && mig.Version > g.upTo) {
			continue
		}
		if mig.Up.Func != nil {
			return fmt.Errorf("%d_%s is a Go migration; a script cannot include it", mig.Version, mig.Name)
		}
		migs = append(migs, mig)
	}
	if len(migs) == 0 {
		return errors.New("no migrations in the requested range")
	}
	return m.WriteScript(stdout, migs, migrate.DirUp)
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

func version() string {
	if Version != "" {
		return Version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "dev"
}

func runSync(ctx context.Context, g globals, rest []string, stdout io.Writer) error {
	sub := ""
	if len(rest) > 0 {
		sub = rest[0]
	}
	drop, status := sub == "drop", sub == "status"
	if len(rest) > 1 || !slices.Contains([]string{"", "drop", "status", "verify", "check"}, sub) {
		return usageError{fmt.Sprintf("unexpected argument %q", rest[len(rest)-1])}
	}
	if g.target == "" {
		return usageError{"no target: pass --target or set SYNC_TARGET_URL"}
	}
	target := datasync.Options{TargetURL: g.target}
	if !datasync.IsDocumentURL(g.target) {
		dst, dstDialect, err := dburl.Open(g.target)
		if err != nil {
			return fmt.Errorf("target: %w", err)
		}
		defer dst.Close()
		target = datasync.Options{Target: dst, TargetDialect: dstDialect}
	}
	if drop {
		opts := target
		opts.Job = g.job
		if g.source != "" {
			src, srcDialect, err := dburl.Open(g.source)
			if err != nil {
				return fmt.Errorf("source: %w", err)
			}
			defer src.Close()
			opts.Source, opts.SourceDialect = src, srcDialect
		}
		if err := datasync.Drop(ctx, opts); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "forgot job %s; the next sync copies every table again\n", g.job)
		if g.source != "" {
			fmt.Fprintln(stdout, "removed what sync added to the source to follow its changes")
		}
		return nil
	}
	if status {
		opts := target
		opts.Job = g.job
		st, err := datasync.Status(ctx, opts)
		if err != nil {
			return err
		}
		printSyncStatus(stdout, st)
		return nil
	}
	if g.source == "" {
		return usageError{"no source: pass --source or set SYNC_SOURCE_URL"}
	}
	names, err := datasync.ParseNames(g.names)
	if err != nil {
		return usageError{err.Error()}
	}
	src, srcDialect, err := dburl.Open(g.source)
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	defer src.Close()
	schemas := splitList(g.schemas)
	if sub == "" && len(schemas) > 0 && srcDialect.Family() != "sqlite" {
		if err := createSchemas(ctx, g.target, schemas); err != nil {
			return err
		}
	}
	opts := datasync.Options{
		Source: src, SourceDialect: srcDialect, SourceURL: g.source,
		Target: target.Target, TargetDialect: target.TargetDialect, TargetURL: target.TargetURL,
		Tables: splitList(g.tables), Exclude: splitList(g.exclude), Schemas: schemas, Job: g.job, Batch: g.batch, Names: names, Types: g.types, Once: g.once,
		Rename: g.rename, Columns: g.columns, Where: g.where, Add: g.add,
		TargetWhere: g.targetWhere, TargetAdd: g.targetAdd, OnDelete: g.onDel, Indexes: g.indexes,
		Progress: func(p datasync.Progress) {
			switch {
			case p.Note != "":
				fmt.Fprintf(stdout, "%s: %s\n", p.Table, p.Note)
			case len(p.Added) > 0:
				fmt.Fprintf(stdout, "%s: the source added columns %s; adding them to the target and copying the table again\n", p.Table, strings.Join(p.Added, ", "))
			case p.Changes > 0:
				fmt.Fprintf(stdout, "%s: applied %d changed rows\n", p.Table, p.Changes)
			case p.Skipped:
				fmt.Fprintf(stdout, "%s: already copied (%d rows)\n", p.Table, p.Rows)
			case p.Done:
				fmt.Fprintf(stdout, "%s: copied %d rows\n", p.Table, p.Rows)
			}
		},
	}
	switch {
	case sub == "verify":
		return verifySync(ctx, opts, stdout)
	case sub == "check":
		check := datasync.CheckSync
		if g.copyOnly {
			check = datasync.Check
		}
		if err := check(ctx, opts); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "job %s: ready to sync\n", g.job)
		return nil
	case g.copyOnly:
		err = datasync.Copy(ctx, opts)
	default:
		err = datasync.Sync(ctx, opts)
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w; run the same command again to continue from the last committed page", err)
	}
	if err == nil && !g.once && !g.copyOnly {
		fmt.Fprintln(stdout, "stopped; run the same command again to continue")
	}
	return err
}

// verifySync prints what datasync.Verify found and fails when a table
// differs.
func verifySync(ctx context.Context, opts datasync.Options, stdout io.Writer) error {
	checks, err := datasync.Verify(ctx, opts)
	if err != nil {
		return err
	}
	bad := 0
	for _, c := range checks {
		switch {
		case c.Problem != "":
			fmt.Fprintf(stdout, "%s: %s\n", c.Table, c.Problem)
		case c.OK():
			fmt.Fprintf(stdout, "%s: %d rows match\n", c.Table, c.Rows)
		default:
			fmt.Fprintf(stdout, "%s: %d rows; %d missing, %d different, %d extra on the target\n", c.Table, c.Rows, c.Missing, c.Different, c.Extra)
			for _, e := range c.Examples {
				fmt.Fprintf(stdout, "  %s\n", e)
			}
		}
		if !c.OK() {
			bad++
		}
	}
	if bad > 0 {
		return fmt.Errorf("%d of %d tables differ", bad, len(checks))
	}
	return nil
}

// splitList reads a comma-separated list, dropping blanks.
func splitList(s string) []string {
	var out []string
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func printSyncStatus(w io.Writer, st datasync.JobStatus) {
	if len(st.Tables) == 0 && !st.Following {
		fmt.Fprintf(w, "job %s has not run on this target\n", st.Job)
		return
	}
	fmt.Fprintf(w, "job %s\n", st.Job)
	width := len("changes")
	for _, t := range st.Tables {
		width = max(width, len(t.Table))
	}
	for _, t := range st.Tables {
		state := "copying"
		if t.Done {
			state = "copied"
		}
		fmt.Fprintf(w, "  %-*s  %s, %d rows, %s\n", width, t.Table, state, t.Rows, t.Updated.Format(time.RFC3339))
	}
	if st.Following {
		fmt.Fprintf(w, "  %-*s  %d changed rows applied, at %s, %s\n", width, "changes", st.Changes, st.Position, st.ChangesUpdated.Format(time.RFC3339))
	}
}

// applyConfig fills every flag the command line left unset from its
// environment variable, then the config file, then the built-in default.
func applyConfig(g *globals, set map[string]bool, path, env string) error {
	c, err := loadConfig(path, env)
	if err != nil {
		return err
	}
	str := func(flagName string, dst *string, envVar, fromFile string) {
		if set[flagName] {
			return
		}
		if v := os.Getenv(envVar); envVar != "" && v != "" {
			*dst = v
		} else if fromFile != "" {
			*dst = fromFile
		}
	}
	str("database", &g.database, "DATABASE_URL", c.Database)
	str("dir", &g.dir, "MIGRATIONS_DIR", c.Dir)
	str("table", &g.table, "MIGRATIONS_TABLE", c.Table)
	str("dev-url", &g.devURL, "DEV_DATABASE_URL", c.DevURL)
	str("dialect", &g.dialect, "", c.Dialect)

	s := c.sync[g.job]
	str("source", &g.source, "SYNC_SOURCE_URL", s.Source)
	str("target", &g.target, "SYNC_TARGET_URL", s.Target)
	str("tables", &g.tables, "", strings.Join(s.Tables, ","))
	str("exclude", &g.exclude, "", strings.Join(s.Exclude, ","))
	str("schemas", &g.schemas, "", strings.Join(s.Schemas, ","))
	str("names", &g.names, "", s.Names)
	if !set["batch"] && s.Batch > 0 {
		g.batch = s.Batch
	}
	if !set["once"] {
		g.once = g.once || s.Once
	}
	if !set["copy-only"] {
		g.copyOnly = g.copyOnly || s.CopyOnly
	}
	if !set["indexes"] {
		g.indexes = g.indexes || s.Indexes
	}
	fill(g.types, s.Types)
	fill(g.rename, s.Rename)
	fill(g.where, s.Where)
	fill(g.columns, s.Columns)
	fill(g.targetWhere, s.TargetWhere)
	fill(g.onDel, s.OnDelete)
	fill(g.add, computedColumns(s.Add))
	fill(g.targetAdd, computedColumns(s.TargetAdd))
	return nil
}

func computedColumns(m map[string]computed) map[string]datasync.Computed {
	out := map[string]datasync.Computed{}
	for col, c := range m {
		out[col] = datasync.Computed(c)
	}
	return out
}

// fill copies the file's entries a flag did not give.
func fill[V any](dst, file map[string]V) {
	if dst == nil {
		return
	}
	for k, v := range file {
		if _, ok := dst[k]; !ok {
			dst[k] = v
		}
	}
}
