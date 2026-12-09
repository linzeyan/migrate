package migrate

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

var (
	// CockroachDB is the dialect for CockroachDB. It has no advisory locks,
	// so runners serialize on a row lock in <table>_lock instead. By default
	// CockroachDB commits a transaction before running DDL in it
	// (autocommit_before_ddl), so a failed migration keeps the statements
	// before it; add autocommit_before_ddl=false to the connection URL to roll
	// them back.
	CockroachDB Dialect = cockroach{}
	// TiDB is the dialect for TiDB. Like MySQL it commits DDL implicitly.
	TiDB Dialect = tidb{}
	// SingleStore is the dialect for SingleStore (MemSQL). Like MySQL it
	// commits DDL implicitly.
	SingleStore Dialect = singlestore{}
)

type cockroach struct{ postgres }

func (cockroach) Name() string { return "cockroachdb" }

func (cockroach) transactionalDDL(ctx context.Context, conn *sql.Conn) bool {
	var v string
	return conn.QueryRowContext(ctx, `SHOW autocommit_before_ddl`).Scan(&v) == nil && v == "off"
}

func (cockroach) lock(ctx context.Context, db *sql.DB, _ *sql.Conn, table string) (func(context.Context) error, error) {
	return leaseLock(ctx, db, table+"_lock")
}

func (cockroach) dropAllTables(ctx context.Context, conn *sql.Conn, table string) error {
	names, err := queryStrings(ctx, conn,
		`SELECT quote_ident(tablename) FROM pg_tables WHERE schemaname = current_schema() AND tablename <> $1`,
		lockTableBase(table))
	if err != nil || len(names) == 0 {
		return err
	}
	_, err = conn.ExecContext(ctx, `DROP TABLE IF EXISTS `+strings.Join(names, ", ")+` CASCADE`)
	return err
}

func lockTableBase(table string) string {
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		table = table[i+1:]
	}
	return table + "_lock"
}

const leaseTTL = 30 * time.Second

func leaseLock(ctx context.Context, db *sql.DB, lockTable string) (func(context.Context) error, error) {
	fail := func(err error) (func(context.Context) error, error) {
		return nil, fmt.Errorf("acquire lock row in %s: %w", lockTable, err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+lockTable+
		` (id INT PRIMARY KEY, owner STRING NOT NULL, expires TIMESTAMPTZ NOT NULL)`); err != nil {
		return fail(err)
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	owner := hex.EncodeToString(b)
	ttl := fmt.Sprintf(`INTERVAL '%d seconds'`, int(leaseTTL.Seconds()))
	for {
		r, err := db.ExecContext(ctx, `INSERT INTO `+lockTable+` AS l (id, owner, expires) VALUES (1, $1, now() + `+ttl+`)
ON CONFLICT (id) DO UPDATE SET owner = excluded.owner, expires = excluded.expires WHERE l.expires < now()`, owner)
		if err != nil && !strings.Contains(err.Error(), "40001") {
			return fail(err)
		}
		if err == nil {
			if n, _ := r.RowsAffected(); n == 1 {
				break
			}
		}
		select {
		case <-ctx.Done():
			return fail(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(leaseTTL / 3)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				_, _ = db.ExecContext(context.Background(), `UPDATE `+lockTable+` SET expires = now() + `+ttl+` WHERE id = 1 AND owner = $1`, owner)
			}
		}
	}()
	return func(ctx context.Context) error {
		close(stop)
		<-done
		_, err := db.ExecContext(ctx, `DELETE FROM `+lockTable+` WHERE id = 1 AND owner = $1`, owner)
		return err
	}, nil
}

type tidb struct{ mysql }

func (tidb) Name() string { return "tidb" }

type singlestore struct{ mysql }

func (singlestore) Name() string { return "singlestore" }
