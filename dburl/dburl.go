// Package dburl opens a database from a URL and picks the matching
// migrate.Dialect. Importing it links every supported driver.
package dburl

import (
	"database/sql"
	"errors"
	"fmt"
	neturl "net/url"
	"strings"

	mysqldrv "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/linzeyan/migrate"
	_ "github.com/microsoft/go-mssqldb"
	_ "modernc.org/sqlite"
)

// Open turns a database URL into a *sql.DB and its migrate.Dialect.
//
//	postgres://user:pass@host:5432/db?sslmode=disable   (also postgresql://)
//	cockroachdb://user:pass@host:26257/db                (also cockroach://, crdb://)
//	mysql://user:pass@host:3306/db                      (also mariadb://; parseTime is forced on)
//	tidb://user:pass@host:4000/db
//	sqlserver://user:pass@host:1433?database=db         (also mssql://; packet size defaults to 32767)
//	sqlite:///absolute/path.db, sqlite://relative.db    (busy_timeout defaults to 10s)
func Open(url string) (*sql.DB, migrate.Dialect, error) {
	d, err := Dialect(url)
	if err != nil {
		return nil, nil, err
	}
	_, rest, _ := strings.Cut(url, ":")
	switch d.Family() {
	case "postgres":
		db, err := sql.Open("pgx", "postgres:"+rest)
		return db, d, err
	case "mysql":
		dsn, err := mysqlDSN(url)
		if err != nil {
			return nil, nil, err
		}
		db, err := sql.Open("mysql", dsn)
		return db, d, err
	case "sqlserver":
		db, err := sql.Open("sqlserver", sqlServerDSN(rest))
		return db, d, err
	}
	path := strings.TrimPrefix(rest, "//")
	if path == "" {
		return nil, nil, errors.New("sqlite URL has no path")
	}
	if !strings.Contains(path, "busy_timeout") {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		path += sep + "_pragma=busy_timeout(10000)"
	}
	db, err := sql.Open("sqlite", path)
	return db, d, err
}

// sqlServerDSN is the driver's DSN for the part of a SQL Server URL after
// the scheme, with the largest packet size unless the URL picks one.
func sqlServerDSN(rest string) string {
	dsn := "sqlserver:" + rest
	u, err := neturl.Parse(dsn)
	if err != nil || u.Query().Has("packet size") {
		return dsn
	}
	q := u.Query()
	q.Set("packet size", "32767")
	u.RawQuery = q.Encode()
	return u.String()
}

// Dialect returns the migrate.Dialect for a URL's scheme without opening a
// connection; "postgres://" alone is enough.
func Dialect(url string) (migrate.Dialect, error) {
	scheme, _, ok := strings.Cut(url, ":")
	if !ok {
		return nil, fmt.Errorf("database URL has no scheme; expected postgres://… or sqlite://…")
	}
	d, ok := map[string]migrate.Dialect{
		"postgres": migrate.Postgres, "postgresql": migrate.Postgres,
		"cockroachdb": migrate.CockroachDB, "cockroach": migrate.CockroachDB, "crdb": migrate.CockroachDB,
		"mysql": migrate.MySQL, "mariadb": migrate.MySQL, "tidb": migrate.TiDB,
		"sqlserver": migrate.SQLServer, "mssql": migrate.SQLServer,
		"sqlite": migrate.SQLite, "sqlite3": migrate.SQLite,
	}[strings.ToLower(scheme)]
	if !ok {
		return nil, fmt.Errorf("unsupported database scheme %q (supported: postgres, cockroachdb, mysql, mariadb, tidb, sqlserver, sqlite)", scheme)
	}
	return d, nil
}

func mysqlDSN(raw string) (string, error) {
	u, err := neturl.Parse(raw)
	if ue, ok := errors.AsType[*neturl.Error](err); ok {
		return "", fmt.Errorf("mysql URL: %w", ue.Err)
	}
	if err != nil {
		return "", fmt.Errorf("mysql URL: invalid")
	}
	cfg, err := mysqldrv.ParseDSN("/?" + u.RawQuery)
	if err != nil {
		return "", fmt.Errorf("mysql URL parameters: %w", err)
	}
	cfg.User = u.User.Username()
	cfg.Passwd, _ = u.User.Password()
	cfg.Net = "tcp"
	cfg.Addr = u.Host
	if u.Port() == "" {
		cfg.Addr = u.Hostname() + ":3306"
	}
	cfg.DBName = strings.TrimPrefix(u.Path, "/")
	cfg.ParseTime = true
	return cfg.FormatDSN(), nil
}
