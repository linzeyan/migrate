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
//	tidb://user:pass@host:4000/db, singlestore://user:pass@host:3306/db
//	sqlserver://user:pass@host:1433?database=db         (also mssql://)
//	sqlite:///absolute/path.db, sqlite://relative.db    (busy_timeout defaults to 10s)
func Open(url string) (*sql.DB, migrate.Dialect, error) {
	scheme, rest, ok := strings.Cut(url, ":")
	if !ok {
		return nil, nil, fmt.Errorf("database URL has no scheme; expected postgres://… or sqlite://…")
	}
	pgDialects := map[string]migrate.Dialect{
		"postgres": migrate.Postgres, "postgresql": migrate.Postgres,
		"cockroachdb": migrate.CockroachDB, "cockroach": migrate.CockroachDB, "crdb": migrate.CockroachDB,
	}
	myDialects := map[string]migrate.Dialect{
		"mysql": migrate.MySQL, "mariadb": migrate.MySQL, "tidb": migrate.TiDB,
		"singlestore": migrate.SingleStore, "memsql": migrate.SingleStore,
	}
	if d, ok := pgDialects[strings.ToLower(scheme)]; ok {
		db, err := sql.Open("pgx", "postgres:"+rest)
		return db, d, err
	}
	if d, ok := myDialects[strings.ToLower(scheme)]; ok {
		dsn, err := mysqlDSN(url)
		if err != nil {
			return nil, nil, err
		}
		db, err := sql.Open("mysql", dsn)
		return db, d, err
	}
	switch strings.ToLower(scheme) {
	case "sqlserver", "mssql":
		db, err := sql.Open("sqlserver", "sqlserver:"+rest)
		return db, migrate.SQLServer, err
	case "sqlite", "sqlite3":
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
		return db, migrate.SQLite, err
	}
	return nil, nil, fmt.Errorf("unsupported database scheme %q (supported: postgres, cockroachdb, mysql, mariadb, tidb, singlestore, sqlserver, sqlite)", scheme)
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
