// Package diff writes migrations for you: it compares the schema your
// existing migrations produce with a desired schema and returns the
// statements that move one to the other, in both directions.
//
// The desired schema is either a declarative SQL file (FromSQL) or a live
// database you changed by hand (FromDB). Existing migrations are replayed on
// a scratch schema inside a dev database, which must be the same engine and
// version as production and may be a throwaway container; diff creates and
// drops its own scratch schemas there and leaves the rest alone. SQLite needs
// no dev database: temporary files are used.
//
// PostgreSQL, MySQL/MariaDB and SQLite are supported, through the Apache-2.0
// Atlas engine (ariga.io/atlas). SQL Server is not: Atlas's open-source
// module has no SQL Server driver.
//
//	plan, err := diff.Generate(ctx, diff.Options{
//		Dialect:    migrate.Postgres,
//		Dev:        devDB,
//		Migrations: m.Migrations(),
//	}, diff.FromSQL(schemaSQL))
package diff

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	atlasmigrate "ariga.io/atlas/sql/migrate"
	"ariga.io/atlas/sql/mysql"
	"ariga.io/atlas/sql/postgres"
	"ariga.io/atlas/sql/schema"
	"ariga.io/atlas/sql/sqlite"
	"github.com/linzeyan/migrate"
	_ "modernc.org/sqlite"
)

// ErrUnsupported is returned for dialects diff cannot handle: SQL Server,
// which Atlas's open-source module has no driver for, and SingleStore, which
// has not been verified with it.
var ErrUnsupported = errors.New("schema diff does not support SQL Server or SingleStore")

// Options configures Generate.
type Options struct {
	// Dialect of the dev database and the migrations.
	Dialect migrate.Dialect
	// Dev is a database diff may create and drop scratch schemas in
	// (PostgreSQL: schemas; MySQL: databases). Ignored for SQLite.
	Dev *sql.DB
	// Migrations are replayed in order to get the current schema; usually
	// Migrator.Migrations(). Go migrations run too.
	Migrations []*migrate.Migration
	// Table is the history table, left out of the comparison;
	// migrate.DefaultTable when empty.
	Table string
}

// Target supplies the desired schema.
type Target interface {
	inspect(ctx context.Context, e *engine) (*snapshot, error)
}

// FromSQL is a desired schema written as plain SQL (CREATE TABLE …),
// split into statements the same way migration files are.
func FromSQL(src string) Target { return sqlTarget(src) }

// FromDB is a desired schema read from a live database's current schema.
func FromDB(db *sql.DB) Target { return dbTarget{db} }

// Plan is the result of Generate.
type Plan struct {
	// Up moves the current schema to the desired one; Down moves it back.
	Up, Down []string
	// NoTransaction is set when the statements cannot run inside a
	// transaction (Atlas says so for some SQLite table rebuilds).
	NoTransaction bool
	// Warnings name objects diff cannot compare (views, functions,
	// procedures, triggers, events) that exist on only one side. Their
	// changes are not in Up or Down; write them by hand. Objects present on
	// both sides are not compared at all, so a changed view body goes unseen.
	Warnings []string
}

// Empty reports whether the tables already match. Check Warnings too.
func (p *Plan) Empty() bool { return len(p.Up) == 0 }

// Generate compares the schema the migrations produce with target.
func Generate(ctx context.Context, opts Options, target Target) (*Plan, error) {
	e, err := newEngine(opts)
	if err != nil {
		return nil, err
	}
	defer e.close()

	current, err := e.scratch(ctx, func(ctx context.Context, conn *sql.Conn) error {
		for _, m := range opts.Migrations {
			if err := replay(ctx, conn, m); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("replay migrations: %w", err)
	}
	desired, err := target.inspect(ctx, e)
	if err != nil {
		return nil, fmt.Errorf("desired schema: %w", err)
	}
	desired.schema.Name = current.schema.Name
	warnings := onlyOnOneSide(current.others, desired.others)

	up, upTx, err := e.plan(ctx, current.schema, desired.schema)
	if err != nil {
		return nil, err
	}
	if len(up) == 0 {
		return &Plan{Warnings: warnings}, nil
	}
	down, downTx, err := e.plan(ctx, desired.schema, current.schema)
	if err != nil {
		return nil, err
	}
	return &Plan{Up: up, Down: down, NoTransaction: !upTx || !downTx, Warnings: warnings}, nil
}

type snapshot struct {
	schema *schema.Schema
	others []string
}

func onlyOnOneSide(current, desired []string) []string {
	var out []string
	for _, o := range desired {
		if !slices.Contains(current, o) {
			out = append(out, o+" is in the desired schema only; diff cannot create it, add it by hand")
		}
	}
	for _, o := range current {
		if !slices.Contains(desired, o) {
			out = append(out, o+" is not in the desired schema; diff cannot drop it, do it by hand")
		}
	}
	return out
}

func (e *engine) others(ctx context.Context, conn *sql.Conn, name string) ([]string, error) {
	var q string
	switch e.family {
	case "postgres":
		q = `SELECT CASE c.relkind WHEN 'm' THEN 'materialized view ' ELSE 'view ' END || c.relname
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind IN ('v', 'm')
UNION ALL
SELECT CASE p.prokind WHEN 'p' THEN 'procedure ' ELSE 'function ' END || p.proname
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
LEFT JOIN pg_depend d ON d.objid = p.oid AND d.deptype = 'e'
WHERE n.nspname = $1 AND d.objid IS NULL
UNION ALL
SELECT 'trigger ' || t.tgname || ' on ' || c.relname
FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND NOT t.tgisinternal`
	case "mysql":
		q = `SELECT CONCAT('view ', table_name) FROM information_schema.views WHERE table_schema = ?
UNION ALL
SELECT CONCAT(LOWER(routine_type), ' ', routine_name) FROM information_schema.routines WHERE routine_schema = ?
UNION ALL
SELECT CONCAT('trigger ', trigger_name) FROM information_schema.triggers WHERE trigger_schema = ?
UNION ALL
SELECT CONCAT('event ', event_name) FROM information_schema.events WHERE event_schema = ?`
	default:
		q = `SELECT type || ' ' || name FROM sqlite_master WHERE type IN ('view', 'trigger') AND name NOT LIKE 'sqlite_%'`
	}
	args := []any{}
	switch e.family {
	case "postgres":
		args = []any{name}
	case "mysql":
		args = []any{name, name, name, name}
	}
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list views, functions and triggers: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out, rows.Err()
}

// File renders a plan as a migration file.
func (p *Plan) File() string {
	var b strings.Builder
	section := func(name string, stmts []string) {
		b.WriteString("-- +migrate " + name + "\n")
		if p.NoTransaction {
			b.WriteString("-- +migrate NoTransaction\n")
		}
		for _, s := range stmts {
			s = strings.TrimRight(strings.TrimSpace(s), ";") + ";"
			if strings.Contains(s, ";\n") {
				b.WriteString("-- +migrate StatementBegin\n" + s + "\n-- +migrate StatementEnd\n")
			} else {
				b.WriteString(s + "\n")
			}
		}
	}
	section("Up", p.Up)
	b.WriteString("\n")
	section("Down", p.Down)
	return b.String()
}

type sqlTarget string

func (t sqlTarget) inspect(ctx context.Context, e *engine) (*snapshot, error) {
	m, err := migrate.Parse("-- +migrate Up\n"+string(t), e.dialect)
	if err != nil {
		return nil, err
	}
	return e.scratch(ctx, func(ctx context.Context, conn *sql.Conn) error {
		return replay(ctx, conn, m)
	})
}

type dbTarget struct{ db *sql.DB }

func (t dbTarget) inspect(ctx context.Context, e *engine) (*snapshot, error) {
	conn, err := t.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var name string
	switch e.family {
	case "postgres":
		err = conn.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&name)
	case "mysql":
		err = conn.QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&name)
	default:
		name = "main"
	}
	if err != nil {
		return nil, err
	}
	return e.inspectSchema(ctx, conn, name)
}

func replay(ctx context.Context, conn *sql.Conn, m *migrate.Migration) error {
	if m.Up.Func != nil {
		if err := m.Up.Func(ctx, conn); err != nil {
			return fmt.Errorf("%d_%s: %w", m.Version, m.Name, err)
		}
		return nil
	}
	for i, s := range m.Up.Statements {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("%d_%s: statement %d: %w", m.Version, m.Name, i+1, err)
		}
	}
	return nil
}

type engine struct {
	dialect migrate.Dialect
	family  string
	dev     *sql.DB
	table   string
	tmpDir  string
}

func newEngine(opts Options) (*engine, error) {
	table := opts.Table
	if table == "" {
		table = migrate.DefaultTable
	}
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		table = table[i+1:]
	}
	if opts.Dialect == nil || opts.Dialect == migrate.SingleStore {
		return nil, ErrUnsupported
	}
	e := &engine{dialect: opts.Dialect, family: opts.Dialect.Family(), dev: opts.Dev, table: table}
	switch opts.Dialect.Family() {
	case "postgres", "mysql":
		if opts.Dev == nil {
			return nil, errors.New("a dev database is required")
		}
	case "sqlite":
		dir, err := os.MkdirTemp("", "migrate-diff-")
		if err != nil {
			return nil, err
		}
		e.tmpDir = dir
	default:
		return nil, ErrUnsupported
	}
	return e, nil
}

func (e *engine) close() {
	if e.tmpDir != "" {
		_ = os.RemoveAll(e.tmpDir)
	}
}

func (e *engine) driver(q schema.ExecQuerier) (atlasmigrate.Driver, error) {
	switch e.family {
	case "postgres":
		return postgres.Open(q)
	case "mysql":
		return mysql.Open(q)
	default:
		return sqlite.Open(q)
	}
}

func (e *engine) inspectSchema(ctx context.Context, conn *sql.Conn, name string) (*snapshot, error) {
	drv, err := e.driver(conn)
	if err != nil {
		return nil, err
	}
	exclude := []string{e.table}
	if e.dialect == migrate.CockroachDB {
		exclude = append(exclude, e.table+"_lock")
	}
	s, err := drv.InspectSchema(ctx, name, &schema.InspectOptions{Exclude: exclude})
	if err != nil {
		return nil, err
	}
	others, err := e.others(ctx, conn, name)
	if err != nil {
		return nil, err
	}
	return &snapshot{schema: s, others: others}, nil
}

func (e *engine) scratch(ctx context.Context, fill func(context.Context, *sql.Conn) error) (*snapshot, error) {
	if e.family == "sqlite" {
		return e.scratchSQLite(ctx, fill)
	}
	conn, err := e.dev.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "migrate_dev_" + hex.EncodeToString(b)

	create, use, drop := `CREATE SCHEMA `+name, `SET search_path TO `+name, `DROP SCHEMA IF EXISTS `+name+` CASCADE`
	if e.family == "mysql" {
		create, use, drop = `CREATE DATABASE `+name, `USE `+name, `DROP DATABASE IF EXISTS `+name
	}
	if _, err := conn.ExecContext(ctx, create); err != nil {
		return nil, fmt.Errorf("create scratch schema in the dev database: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), drop)
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}()
	if _, err := conn.ExecContext(ctx, use); err != nil {
		return nil, err
	}
	if err := fill(ctx, conn); err != nil {
		return nil, err
	}
	return e.inspectSchema(ctx, conn, name)
}

func (e *engine) scratchSQLite(ctx context.Context, fill func(context.Context, *sql.Conn) error) (*snapshot, error) {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	db, err := sql.Open("sqlite", filepath.Join(e.tmpDir, hex.EncodeToString(b)+".db"))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := fill(ctx, conn); err != nil {
		return nil, err
	}
	return e.inspectSchema(ctx, conn, "main")
}

func (e *engine) plan(ctx context.Context, from, to *schema.Schema) ([]string, bool, error) {
	var drv atlasmigrate.Driver
	var err error
	if e.family == "sqlite" {
		db, oerr := sql.Open("sqlite", filepath.Join(e.tmpDir, "plan.db"))
		if oerr != nil {
			return nil, false, oerr
		}
		defer db.Close()
		drv, err = e.driver(db)
	} else {
		drv, err = e.driver(e.dev)
	}
	if err != nil {
		return nil, false, err
	}
	changes, err := drv.SchemaDiff(from, to)
	if err != nil {
		return nil, false, fmt.Errorf("diff: %w", err)
	}
	changes = slices.DeleteFunc(changes, func(c schema.Change) bool {
		_, ok := c.(*schema.ModifySchema)
		return ok
	})
	if len(changes) == 0 {
		return nil, true, nil
	}
	if e.dialect == migrate.CockroachDB {
		for _, c := range changes {
			if mt, ok := c.(*schema.ModifyTable); ok {
				slices.SortStableFunc(mt.Changes, func(a, b schema.Change) int {
					_, aCol := a.(*schema.AddColumn)
					_, bCol := b.(*schema.AddColumn)
					switch {
					case aCol && !bCol:
						return -1
					case bCol && !aCol:
						return 1
					}
					return 0
				})
			}
		}
	}
	p, err := drv.PlanChanges(ctx, "", changes, func(o *atlasmigrate.PlanOptions) {
		q := ""
		o.SchemaQualifier = &q
	})
	if err != nil {
		return nil, false, fmt.Errorf("plan: %w", err)
	}
	out := make([]string, 0, len(p.Changes))
	for _, c := range p.Changes {
		cmd := c.Cmd
		if e.dialect == migrate.CockroachDB {
			cmd = strings.ReplaceAll(cmd, " NO INHERIT", "")
		}
		out = append(out, cmd)
	}
	return out, p.Transactional, nil
}
