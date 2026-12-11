package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/linzeyan/migrate/datasync"
	"github.com/linzeyan/migrate/dburl"
)

// createSchemas creates on a PostgreSQL, MySQL or SQL Server target the
// schemas or databases it lacks.
func createSchemas(ctx context.Context, target string, schemas []string) error {
	if datasync.IsDocumentURL(target) {
		return nil
	}
	db, d, err := dburl.Open(target)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	defer db.Close()
	for _, s := range schemas {
		var q string
		switch d.Family() {
		case "postgres":
			q = `CREATE SCHEMA IF NOT EXISTS "` + strings.ReplaceAll(s, `"`, `""`) + `"`
		case "mysql":
			q = "CREATE DATABASE IF NOT EXISTS `" + strings.ReplaceAll(s, "`", "``") + "`"
		case "sqlserver":
			q = "IF SCHEMA_ID(N'" + strings.ReplaceAll(s, "'", "''") + "') IS NULL EXEC('CREATE SCHEMA [" +
				strings.ReplaceAll(strings.ReplaceAll(s, "]", "]]"), "'", "''") + "]')"
		default:
			return nil
		}
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("target: create %s: %w", s, err)
		}
	}
	return nil
}
