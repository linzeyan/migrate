package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"strings"
)

// Dialect holds the SQL that differs between databases. Use one of the
// package-level values: Postgres, CockroachDB, MySQL, TiDB,
// SingleStore, SQLServer, SQLite.
type Dialect interface {
	// Name is the dialect's short name, e.g. "postgres", "tidb".
	Name() string
	// Family is the SQL family the dialect speaks: "postgres", "mysql",
	// "sqlserver" or "sqlite". Compatible engines share their family's
	// syntax and drivers.
	Family() string

	createTableSQL(table string) string
	placeholder(n int) string
	beginSQL() string
	rollbackSQL() string
	transactionalDDL(ctx context.Context, conn *sql.Conn) bool
	lock(ctx context.Context, db *sql.DB, conn *sql.Conn, table string) (unlock func(context.Context) error, err error)
	dropAllTables(ctx context.Context, conn *sql.Conn, table string) error
	isBatchSeparator(trimmedLine string) bool
	splitsOnSemicolon() bool
}

var (
	// Postgres is the dialect for PostgreSQL.
	Postgres Dialect = postgres{}
	// MySQL is the dialect for MySQL and MariaDB. Both commit DDL
	// implicitly, so a failed migration can leave earlier statements applied.
	MySQL Dialect = mysql{}
	// SQLServer is the dialect for Microsoft SQL Server. Statements are split
	// on "GO" lines, not on semicolons.
	SQLServer Dialect = sqlserver{}
	// SQLite is the dialect for SQLite.
	SQLite Dialect = sqlite{}
)

type common struct{}

func (common) rollbackSQL() string                              { return "ROLLBACK" }
func (common) transactionalDDL(context.Context, *sql.Conn) bool { return true }
func (common) isBatchSeparator(string) bool                     { return false }
func (common) splitsOnSemicolon() bool                          { return true }

type postgres struct{ common }

func (postgres) Name() string   { return "postgres" }
func (postgres) Family() string { return "postgres" }

func (postgres) createTableSQL(t string) string {
	return `CREATE TABLE IF NOT EXISTS ` + t + ` (
	version     BIGINT PRIMARY KEY,
	name        TEXT NOT NULL,
	batch       INTEGER NOT NULL,
	checksum    TEXT NOT NULL,
	applied_at  TIMESTAMPTZ NOT NULL,
	duration_ms BIGINT NOT NULL
)`
}

func (postgres) placeholder(n int) string { return fmt.Sprintf("$%d", n) }
func (postgres) beginSQL() string         { return "BEGIN" }

func (postgres) lock(ctx context.Context, _ *sql.DB, conn *sql.Conn, table string) (func(context.Context) error, error) {
	key := lockKey(table)
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, key); err != nil {
		if strings.Contains(err.Error(), "pg_advisory_lock") {
			return nil, fmt.Errorf("acquire advisory lock: %w (CockroachDB has none: use a cockroachdb:// URL or migrate.CockroachDB)", err)
		}
		return nil, fmt.Errorf("acquire advisory lock: %w", err)
	}
	return func(ctx context.Context) error {
		_, err := conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, key)
		return err
	}, nil
}

func (postgres) dropAllTables(ctx context.Context, conn *sql.Conn, _ string) error {
	names, err := queryStrings(ctx, conn,
		`SELECT quote_ident(tablename) FROM pg_tables WHERE schemaname = current_schema()`)
	if err != nil || len(names) == 0 {
		return err
	}
	_, err = conn.ExecContext(ctx, `DROP TABLE IF EXISTS `+strings.Join(names, ", ")+` CASCADE`)
	return err
}

type sqlite struct{ common }

func (sqlite) Name() string   { return "sqlite" }
func (sqlite) Family() string { return "sqlite" }

func (sqlite) createTableSQL(t string) string {
	return `CREATE TABLE IF NOT EXISTS ` + t + ` (
	version     INTEGER PRIMARY KEY,
	name        TEXT NOT NULL,
	batch       INTEGER NOT NULL,
	checksum    TEXT NOT NULL,
	applied_at  TIMESTAMP NOT NULL,
	duration_ms INTEGER NOT NULL
)`
}

func (sqlite) placeholder(int) string { return "?" }

func (sqlite) beginSQL() string { return "BEGIN IMMEDIATE" }

func (sqlite) lock(context.Context, *sql.DB, *sql.Conn, string) (func(context.Context) error, error) {
	return func(context.Context) error { return nil }, nil
}

func (sqlite) dropAllTables(ctx context.Context, conn *sql.Conn, _ string) error {
	names, err := queryStrings(ctx, conn,
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		return err
	}
	var fk int
	if err := conn.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fk); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), fmt.Sprintf(`PRAGMA foreign_keys = %d`, fk))
	}()
	for _, n := range names {
		if _, err := conn.ExecContext(ctx, `DROP TABLE IF EXISTS "`+strings.ReplaceAll(n, `"`, `""`)+`"`); err != nil {
			return err
		}
	}
	return nil
}

func lockKey(table string) int64 {
	h := fnv.New64a()
	h.Write([]byte("migrate:" + table))
	return int64(h.Sum64())
}

func queryStrings(ctx context.Context, conn *sql.Conn, q string, args ...any) ([]string, error) {
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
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
	return out, rows.Err()
}
