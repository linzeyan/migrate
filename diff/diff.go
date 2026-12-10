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
// PostgreSQL, CockroachDB, MySQL, MariaDB, TiDB, SQL Server and SQLite are
// supported. On SQL Server the dev database login must be allowed to create
// databases.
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

	"github.com/linzeyan/migrate"
	_ "modernc.org/sqlite"
)

// ErrUnsupported is returned for a missing or unknown Options.Dialect.
var ErrUnsupported = errors.New("schema diff does not support this dialect")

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
	// transaction: SQLite table rebuilds turn foreign keys off around them.
	NoTransaction bool
	// Warnings name objects diff cannot compare (PostgreSQL domains,
	// composite and range types and standalone sequences, MySQL events, SQL
	// Server sequences and synonyms) that exist on only one side. Their
	// changes are not in Up or Down; write them by hand. Objects present on
	// both sides are not compared at all.
	Warnings []string

	batches bool
}

// Empty reports whether the schemas already match. Check Warnings too.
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
	warnings := onlyOnOneSide(current.others, desired.others)

	up, upTx := e.plan(current.schema, desired.schema)
	if len(up) == 0 {
		return &Plan{Warnings: warnings}, nil
	}
	down, downTx := e.plan(desired.schema, current.schema)
	return &Plan{Up: up, Down: down, NoTransaction: !upTx || !downTx, Warnings: warnings, batches: e.family == "sqlserver"}, nil
}

type snapshot struct {
	schema *schemaModel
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
		q = `SELECT CASE t.typtype WHEN 'd' THEN 'domain ' WHEN 'r' THEN 'range type ' ELSE 'composite type ' END || t.typname
FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace LEFT JOIN pg_class c ON c.oid = t.typrelid
WHERE n.nspname = $1 AND (t.typtype IN ('d', 'r') OR (t.typtype = 'c' AND c.relkind = 'c'))
UNION ALL
SELECT 'sequence ' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind = 'S'
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype IN ('a', 'i'))`
	case "mysql":
		q = `SELECT CONCAT('event ', event_name) FROM information_schema.events WHERE event_schema = ?`
	case "sqlserver":
		q = `SELECT CASE o.type WHEN 'SO' THEN 'sequence ' ELSE 'synonym ' END + o.name
FROM sys.objects o WHERE o.schema_id = SCHEMA_ID(@p1) AND o.type IN ('SO', 'SN')`
	default:
		return nil, nil
	}
	rows, err := conn.QueryContext(ctx, q, name)
	if err != nil {
		return nil, fmt.Errorf("list objects diff does not compare: %w", err)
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
			if p.batches {
				b.WriteString(s + "\nGO\n")
			} else if strings.Contains(s[:len(s)-1], ";") {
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
	case "sqlserver":
		err = conn.QueryRowContext(ctx, `SELECT SCHEMA_NAME()`).Scan(&name)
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
	if opts.Dialect == nil {
		return nil, ErrUnsupported
	}
	e := &engine{dialect: opts.Dialect, family: opts.Dialect.Family(), dev: opts.Dev, table: table}
	switch opts.Dialect.Family() {
	case "postgres", "mysql", "sqlserver":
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

func (e *engine) inspectSchema(ctx context.Context, conn *sql.Conn, name string) (*snapshot, error) {
	var s *schemaModel
	var err error
	switch e.family {
	case "postgres":
		s, err = inspectPostgres(ctx, conn, name)
	case "mysql":
		s, err = inspectMySQL(ctx, conn, name, e.dialect == migrate.TiDB)
	case "sqlserver":
		s, err = inspectSQLServer(ctx, conn, name)
	default:
		s, err = inspectSQLite(ctx, conn)
	}
	if err != nil {
		return nil, err
	}
	delete(s.tables, e.table)
	if e.dialect == migrate.CockroachDB {
		delete(s.tables, e.table+"_lock")
	}
	if s.objects, err = e.inspectObjects(ctx, conn, name); err != nil {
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
	switch e.family {
	case "mysql":
		create, use, drop = `CREATE DATABASE `+name, `USE `+name, `DROP DATABASE IF EXISTS `+name
	case "sqlserver":
		create, use, drop = `CREATE DATABASE `+name, `USE `+name, `USE master; DROP DATABASE IF EXISTS `+name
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
	if e.family == "sqlserver" {
		if err := conn.QueryRowContext(ctx, `SELECT SCHEMA_NAME()`).Scan(&name); err != nil {
			return nil, err
		}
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

func (e *engine) plan(from, to *schemaModel) ([]string, bool) {
	var stmts []string
	var transactional bool
	switch e.family {
	case "postgres":
		stmts, transactional = planTables(pgDDL{crdb: e.dialect == migrate.CockroachDB}, from, to)
	case "mysql":
		stmts, transactional = planTables(myDDL{tidb: e.dialect == migrate.TiDB}, from, to)
	case "sqlserver":
		stmts, transactional = planTables(msDDL{from: from}, from, to)
	default:
		stmts, transactional = planSQLite(from, to)
	}
	drops, creates := planObjects(from.objects, to.objects, changedTables(from, to, e.family == "sqlite"))
	return slices.Concat(drops, stmts, creates), transactional
}
