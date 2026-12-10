package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type mysql struct{ common }

func (mysql) Name() string   { return "mysql" }
func (mysql) Family() string { return "mysql" }

func (mysql) createTableSQL(t string) string {
	return `CREATE TABLE IF NOT EXISTS ` + t + ` (
	version     BIGINT NOT NULL PRIMARY KEY,
	name        VARCHAR(255) NOT NULL,
	batch       INT NOT NULL,
	checksum    CHAR(64) NOT NULL,
	applied_at  DATETIME(6) NOT NULL,
	duration_ms BIGINT NOT NULL
)`
}

func (mysql) placeholder(int) string                           { return "?" }
func (mysql) beginSQL() string                                 { return "START TRANSACTION" }
func (mysql) transactionalDDL(context.Context, *sql.Conn) bool { return false }
func (mysql) lockName(t string) string                         { return fmt.Sprintf("migrate:%x", lockKey(t)) }

func (d mysql) lock(ctx context.Context, _ *sql.DB, conn *sql.Conn, table string) (func(context.Context) error, error) {
	name := d.lockName(table)
	for {
		var got sql.NullInt64
		err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?, 10)`, name).Scan(&got)
		if err != nil && (ctx.Err() != nil || !strings.Contains(err.Error(), "pessimistic lock retry limit reached")) {
			return nil, fmt.Errorf("acquire lock: %w", err)
		}
		if got.Valid && got.Int64 == 1 {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("acquire lock: %w", err)
		}
	}
	return func(ctx context.Context) error {
		_, err := conn.ExecContext(ctx, `SELECT RELEASE_LOCK(?)`, name)
		return err
	}, nil
}

func (mysql) dropAllTables(ctx context.Context, conn *sql.Conn, _ string) error {
	names, err := queryStrings(ctx, conn,
		`SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'`)
	if err != nil || len(names) == 0 {
		return err
	}
	for i, n := range names {
		names[i] = "`" + strings.ReplaceAll(n, "`", "``") + "`"
	}
	if _, err := conn.ExecContext(ctx, `SET FOREIGN_KEY_CHECKS = 0`); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), `SET FOREIGN_KEY_CHECKS = 1`)
	}()
	_, err = conn.ExecContext(ctx, `DROP TABLE IF EXISTS `+strings.Join(names, ", "))
	return err
}
