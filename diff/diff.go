// Package diff writes migrations for you: it compares the schema your
// existing migrations produce with a desired schema and returns the
// statements that move one to the other, in both directions.
//
// The desired schema is either a declarative SQL file (FromSQL) or a live
// database you changed by hand (FromDB). Existing migrations are replayed on
// a scratch schema inside a dev database, which must be the same engine and
// version as production and may be a throwaway container; diff creates and
// drops its own scratch schemas there and leaves the rest alone. SQLite needs
// no dev database: in-memory databases are used.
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
	inspect(ctx context.Context, e *engine) (*schemaModel, error)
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

	batches bool
}

// Empty reports whether the schemas already match.
func (p *Plan) Empty() bool { return len(p.Up) == 0 }

// Generate compares the schema the migrations produce with target.
func Generate(ctx context.Context, opts Options, target Target) (*Plan, error) {
	e, err := newEngine(opts)
	if err != nil {
		return nil, err
	}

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

	up, upTx := e.plan(current, desired)
	if len(up) == 0 {
		return &Plan{}, nil
	}
	down, downTx := e.plan(desired, current)
	return &Plan{Up: up, Down: down, NoTransaction: !upTx || !downTx, batches: e.family == "sqlserver"}, nil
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

func (t sqlTarget) inspect(ctx context.Context, e *engine) (*schemaModel, error) {
	m, err := migrate.Parse("-- +migrate Up\n"+string(t), e.dialect)
	if err != nil {
		return nil, err
	}
	return e.scratch(ctx, func(ctx context.Context, conn *sql.Conn) error {
		return replay(ctx, conn, m)
	})
}

type dbTarget struct{ db *sql.DB }

func (t dbTarget) inspect(ctx context.Context, e *engine) (*schemaModel, error) {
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
	default:
		return nil, ErrUnsupported
	}
	return e, nil
}

func (e *engine) inspectSchema(ctx context.Context, conn *sql.Conn, name string) (*schemaModel, error) {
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
	if s.types, err = e.inspectTypes(ctx, conn, name); err != nil {
		return nil, err
	}
	return s, nil
}

func (e *engine) scratch(ctx context.Context, fill func(context.Context, *sql.Conn) error) (*schemaModel, error) {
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

func (e *engine) scratchSQLite(ctx context.Context, fill func(context.Context, *sql.Conn) error) (*schemaModel, error) {
	db, err := sql.Open("sqlite", ":memory:")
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
	retyped := retypedNames(from.types, to.types)
	drops, creates := planObjects(from.objects, to.objects, changedTables(from, to, e.family == "sqlite", retyped), retyped)
	return slices.Concat(drops, stmts, creates), transactional
}
