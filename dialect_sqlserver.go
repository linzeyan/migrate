package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type sqlserver struct{ common }

func (sqlserver) Name() string   { return "sqlserver" }
func (sqlserver) Family() string { return "sqlserver" }

func (sqlserver) createTableSQL(t string) string {
	return `IF OBJECT_ID(N'` + t + `', N'U') IS NULL
CREATE TABLE ` + t + ` (
	version     BIGINT NOT NULL PRIMARY KEY,
	name        NVARCHAR(255) NOT NULL,
	batch       INT NOT NULL,
	checksum    CHAR(64) NOT NULL,
	applied_at  DATETIME2 NOT NULL,
	duration_ms BIGINT NOT NULL
)`
}

func (sqlserver) placeholder(n int) string { return fmt.Sprintf("@p%d", n) }
func (sqlserver) beginSQL() string         { return "BEGIN TRANSACTION" }
func (sqlserver) rollbackSQL() string      { return "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION" }
func (sqlserver) splitsOnSemicolon() bool  { return false }

func (sqlserver) isBatchSeparator(line string) bool {
	return strings.EqualFold(strings.TrimSuffix(line, ";"), "GO")
}

func (sqlserver) lock(ctx context.Context, _ *sql.DB, conn *sql.Conn, table string) (func(context.Context) error, error) {
	resource := fmt.Sprintf("migrate:%x", lockKey(table))
	var rc int
	err := conn.QueryRowContext(ctx, `DECLARE @rc INT;
EXEC @rc = sp_getapplock @Resource = @p1, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = -1;
SELECT @rc`, resource).Scan(&rc)
	if err != nil {
		return nil, fmt.Errorf("acquire applock: %w", err)
	}
	if rc < 0 {
		return nil, fmt.Errorf("acquire applock: sp_getapplock returned %d", rc)
	}
	return func(ctx context.Context) error {
		_, err := conn.ExecContext(ctx, `EXEC sp_releaseapplock @Resource = @p1, @LockOwner = 'Session'`, resource)
		return err
	}, nil
}

func (sqlserver) dropAllTables(ctx context.Context, conn *sql.Conn, _ string) error {
	fks, err := queryStrings(ctx, conn, `SELECT 'ALTER TABLE ' + QUOTENAME(s.name) + '.' + QUOTENAME(t.name) +
	' DROP CONSTRAINT ' + QUOTENAME(fk.name)
FROM sys.foreign_keys fk
JOIN sys.tables t ON t.object_id = fk.parent_object_id
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = SCHEMA_NAME()`)
	if err != nil {
		return err
	}
	for _, q := range fks {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	tables, err := queryStrings(ctx, conn, `SELECT QUOTENAME(s.name) + '.' + QUOTENAME(t.name)
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = SCHEMA_NAME()`)
	if err != nil || len(tables) == 0 {
		return err
	}
	_, err = conn.ExecContext(ctx, `DROP TABLE `+strings.Join(tables, ", "))
	return err
}
