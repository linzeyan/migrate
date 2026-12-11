package datasync

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"strings"

	mssql "github.com/microsoft/go-mssqldb"
)

// msBulkRows is the page size from which SQL Server pages are bulk copied
// into a staging table and merged from there.
const msBulkRows = 50

// msStageType is the staging column type for a value of kind k: the type
// the driver would send it as, so that CAST to the target type behaves as
// it does for the parameters of upsertSQL.
func msStageType(k kind) string {
	switch k {
	case kindBool:
		return "bit"
	case kindInt16, kindInt32, kindInt64:
		return "bigint"
	case kindFloat32, kindFloat64:
		return "float"
	case kindBytes:
		return "varbinary(max)"
	case kindDate, kindTimestamp, kindTimestampTZ:
		return "datetimeoffset(7)"
	}
	return "nvarchar(max)"
}

func (w *writer) msStage() (name, create string, cols []string) {
	h := fnv.New64a()
	h.Write([]byte(w.t.out()))
	defs := make([]string, len(w.t.cols))
	cols = make([]string, len(w.t.cols))
	for i, c := range w.t.cols {
		k := c.kind
		if c.dst != nil {
			k = c.dst.kind
		}
		cols[i] = fmt.Sprintf("v%d", i+1)
		defs[i] = "[" + cols[i] + "] " + msStageType(k) + " NULL"
		h.Write([]byte(defs[i]))
	}
	name = fmt.Sprintf("#migrate_stage_%x", h.Sum64())
	return name, "IF OBJECT_ID(N'tempdb.." + name + "') IS NULL CREATE TABLE " + name + " (" + strings.Join(defs, ", ") + ")", cols
}

// msBulkUpsert writes the bound rows in args the way upsertSQL does, but
// sends them with a bulk copy into a staging table: a MERGE over VALUES
// with a parameter per value is several times slower.
func (w *writer) msBulkUpsert(ctx context.Context, tx *sql.Tx, args []any) error {
	name, create, cols := w.msStage()
	for _, q := range []string{create, "TRUNCATE TABLE " + name} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("staging table: %w", err)
		}
	}
	stmt, err := tx.PrepareContext(ctx, mssql.CopyIn(name, mssql.BulkOptions{Tablock: true}, cols...))
	if err != nil {
		return fmt.Errorf("bulk copy: %w", err)
	}
	defer func() { _ = stmt.Close() }()
	per := len(w.t.cols)
	for at := 0; at < len(args); at += per {
		if _, err := stmt.ExecContext(ctx, args[at:at+per]...); err != nil {
			return fmt.Errorf("bulk copy: %w", err)
		}
	}
	if _, err := stmt.ExecContext(ctx); err != nil {
		return fmt.Errorf("bulk copy: %w", err)
	}
	if w.msMerge == "" {
		colls := make([]string, len(w.t.cols))
		err := scanEach(ctx, tx, `SELECT name, COALESCE(collation_name, '') FROM sys.columns WHERE object_id = OBJECT_ID(@p1)`,
			[]any{quoteIdent("sqlserver", w.t.out())}, func(r *sql.Rows) error {
				var col, coll string
				if err := r.Scan(&col, &coll); err != nil {
					return err
				}
				for i, c := range w.t.cols {
					if c.out() == col {
						colls[i] = coll
					}
				}
				return nil
			})
		if err != nil {
			return fmt.Errorf("target collations: %w", err)
		}
		w.msMerge = msMergeSQL(w.t, w.types, colls, name)
	}
	_, err = tx.ExecContext(ctx, w.msMerge)
	return err
}

func scanEach(ctx context.Context, tx *sql.Tx, q string, args []any, each func(*sql.Rows) error) error {
	rows, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := each(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}
