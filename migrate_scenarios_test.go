package migrate_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

func TestCanceledContextRollsBackAndReleasesTheLock(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx, cancel := context.WithCancel(context.Background())
		fsys := fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;")}
		slow := migrate.GoMigration{Version: 2, Name: "slow", Up: func(ctx context.Context, db migrate.Execer) error {
			if _, err := db.ExecContext(ctx, `INSERT INTO a (id) VALUES (1)`); err != nil {
				return err
			}
			cancel()
			_, err := db.ExecContext(ctx, `INSERT INTO a (id) VALUES (2)`)
			return err
		}}
		m, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{Go: []migrate.GoMigration{slow}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Up(ctx, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}

		done := make(chan error, 1)
		go func() {
			rows, err := newMigrator(t, tg, fsys).Status(context.Background())
			if err == nil && (rows[0].State != migrate.Applied || len(rows) != 1) {
				err = fmt.Errorf("status after cancel: %+v", rows)
			}
			if err == nil {
				_, err = newMigrator(t, tg, fsys).Up(context.Background(), 0)
			}
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("the next run is still waiting: the canceled run kept its lock")
		}
		var n int
		if err := tg.DB.QueryRow(`SELECT COUNT(*) FROM a`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("the canceled Go migration's insert must be rolled back: n=%d %v", n, err)
		}
	})
}

func TestPanickingGoMigrationBecomesAnError(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;")}
		bad := migrate.GoMigration{Version: 2, Name: "bad", Up: func(ctx context.Context, db migrate.Execer) error {
			if _, err := db.ExecContext(ctx, `INSERT INTO a (id) VALUES (1)`); err != nil {
				return err
			}
			panic("unexpected state")
		}}
		m, err := migrate.New(tg.DB, tg.Dialect, fsys, migrate.Config{Go: []migrate.GoMigration{bad}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.Up(ctx, 0)
		if err == nil || !strings.Contains(err.Error(), "panic") {
			t.Fatalf("a panic in a migration must come back as an error, got %v", err)
		}
		var n int
		if err := tg.DB.QueryRow(`SELECT COUNT(*) FROM a`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("work before the panic must be rolled back: n=%d %v", n, err)
		}
		if _, err := newMigrator(t, tg, fsys).Up(ctx, 0); err != nil {
			t.Fatalf("after a panic the next run must not be blocked: %v", err)
		}
	})
}

func TestGolangMigrateHistoryTableGetsAClearError(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		boolType := "BOOLEAN"
		if tg.Name == "sqlserver" {
			boolType = "BIT"
		}
		testdb.MustExec(t, tg.DB, `CREATE TABLE schema_migrations (version BIGINT NOT NULL PRIMARY KEY, dirty `+boolType+` NOT NULL)`)
		testdb.MustExec(t, tg.DB, `INSERT INTO schema_migrations (version, dirty) VALUES (3, `+falseLiteral(tg)+`)`)
		m := newMigrator(t, tg, fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;")})
		_, err := m.Up(context.Background(), 0)
		if err == nil || !strings.Contains(err.Error(), "golang-migrate") || !strings.Contains(err.Error(), "--table") {
			t.Fatalf("an existing golang-migrate table must be named in the error with a way out, got %v", err)
		}
		if tableExists(t, tg, "a") {
			t.Fatal("nothing may run against a history table we do not understand")
		}
	})
}

func falseLiteral(tg testdb.Target) string {
	if tg.Dialect.Family() == "postgres" {
		return "false"
	}
	return "0"
}

func TestCustomHistoryTablesAreIndependent(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		a, err := migrate.New(tg.DB, tg.Dialect, fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;")}, migrate.Config{Table: "app_a_migrations"})
		if err != nil {
			t.Fatal(err)
		}
		b, err := migrate.New(tg.DB, tg.Dialect, fstest.MapFS{"1_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;")}, migrate.Config{Table: "app_b_migrations"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if res, err := b.Up(ctx, 0); err != nil || len(res) != 1 {
			t.Fatalf("version 1 in another history table is a different migration: %v %v", versions(res), err)
		}
		if _, err := a.Rollback(ctx, 0); err != nil {
			t.Fatal(err)
		}
		if tableExists(t, tg, "a") || !tableExists(t, tg, "b") {
			t.Fatal("rolling back one app must not touch the other")
		}
	})
}

func TestFreshClearsASchemaQualifiedHistoryTable(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Dialect.Family() != "postgres" && tg.Name != "sqlserver" {
			t.Skip("schemas inside one database: PostgreSQL and SQL Server")
		}
		testdb.MustExec(t, tg.DB, `CREATE SCHEMA meta`)
		t.Cleanup(func() {
			if tg.Dialect.Family() == "postgres" {
				_, _ = tg.DB.Exec(`DROP SCHEMA meta CASCADE`)
			} else {
				_, _ = tg.DB.Exec(`DROP TABLE IF EXISTS meta.history`)
				_, _ = tg.DB.Exec(`DROP SCHEMA meta`)
			}
		})
		ctx := context.Background()
		m, err := migrate.New(tg.DB, tg.Dialect, fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;")}, migrate.Config{Table: "meta.history"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		res, err := m.Fresh(ctx)
		if err != nil || len(res) != 1 {
			t.Fatalf("fresh drops table a, so it must apply 1_a again even though the history lives in another schema: %v %v", versions(res), err)
		}
		if !tableExists(t, tg, "a") {
			t.Fatal("table a missing after fresh")
		}
	})
}

func TestRollbackRefusesWhenAFileIsMissing(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE a;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
		}
		if _, err := newMigrator(t, tg, fsys).Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		delete(fsys, "1_a.sql")
		_, err := newMigrator(t, tg, fsys).Rollback(ctx, 0)
		if err == nil || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("want missing-file error, got %v", err)
		}
		if !tableExists(t, tg, "b") {
			t.Fatal("2_b was rolled back although the batch could not be reverted completely")
		}
	})
}

func TestFailedDownLeavesHistoryConsistent(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{
			"1_a.sql": file("CREATE TABLE a (id INT);", "DROP TABLE does_not_exist;"),
			"2_b.sql": file("CREATE TABLE b (id INT);", "DROP TABLE b;"),
		}
		m := newMigrator(t, tg, fsys)
		if _, err := m.Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		res, err := m.Rollback(ctx, 0)
		var me *migrate.MigrationError
		if !errors.As(err, &me) || me.Direction != migrate.DirDown || me.Version != 1 {
			t.Fatalf("want the Down of 1_a to fail, got %v", err)
		}
		if !eq(versions(res), []int64{2}) {
			t.Fatalf("2_b was reverted before the failure and must be reported: %v", versions(res))
		}
		rows, err := m.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if rows[0].State != migrate.Applied || rows[1].State != migrate.Pending {
			t.Fatalf("history must say 1 applied, 2 pending: %+v", rows)
		}
	})
}

func TestManyMigrationsRoundTrip(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := fstest.MapFS{}
		const n = 60
		for i := 1; i <= n; i++ {
			fsys[fmt.Sprintf("%d_t%d.sql", i, i)] = file(fmt.Sprintf("CREATE TABLE t%d (id INT);", i), fmt.Sprintf("DROP TABLE t%d;", i))
		}
		m := newMigrator(t, tg, fsys)
		if res, err := m.Up(ctx, 0); err != nil || len(res) != n {
			t.Fatalf("up: %d %v", len(res), err)
		}
		if res, err := m.Reset(ctx); err != nil || len(res) != n || res[0].Version != n {
			t.Fatalf("reset must revert all, newest first: %d %v", len(res), err)
		}
	})
}

func TestStepMustNotBeNegative(t *testing.T) {
	m, err := migrate.New(nil, migrate.SQLite, fstest.MapFS{}, migrate.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Up(context.Background(), -1); err == nil {
		t.Error("Up(-1) must be rejected, not treated as 'all'")
	}
	if _, err := m.Rollback(context.Background(), -1); err == nil {
		t.Error("Rollback(-1) must be rejected, not treated as 'last batch'")
	}
}

func TestRoutineBodiesPerDialect(t *testing.T) {
	bodies := map[string]string{
		"postgres": `CREATE TABLE a (id INT, touched TIMESTAMPTZ);
CREATE FUNCTION touch() RETURNS trigger AS $$
BEGIN
  NEW.touched = now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER a_touch BEFORE INSERT ON a FOR EACH ROW EXECUTE FUNCTION touch();
`,
		"sqlite": `CREATE TABLE a (id INT, touched TEXT);
-- +migrate StatementBegin
CREATE TRIGGER a_touch AFTER INSERT ON a BEGIN
  UPDATE a SET touched = 'yes' WHERE id = NEW.id;
END;
-- +migrate StatementEnd
`,
		"mysql": `CREATE TABLE a (id INT, touched VARCHAR(10));
-- +migrate StatementBegin
CREATE TRIGGER a_touch BEFORE INSERT ON a FOR EACH ROW
BEGIN
  SET NEW.touched = 'yes';
END;
-- +migrate StatementEnd
`,
		"sqlserver": `CREATE TABLE a (id INT, touched VARCHAR(10));
GO
CREATE TRIGGER a_touch ON a AFTER INSERT AS
BEGIN
  SET NOCOUNT ON;
  UPDATE a SET touched = 'yes' WHERE id IN (SELECT id FROM inserted);
END;
GO
`,
	}
	bodies["mariadb"] = bodies["mysql"]
	bodies["cockroachdb"] = bodies["postgres"]
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Name == "tidb" || tg.Name == "singlestore" {
			t.Skip(tg.Name + " has no triggers")
		}
		ctx := context.Background()
		fsys := fstest.MapFS{"1_trigger.sql": {Data: []byte("-- +migrate Up\n" + bodies[tg.Name] + "-- +migrate Down\nDROP TABLE a;\n")}}
		if _, err := newMigrator(t, tg, fsys).Up(ctx, 0); err != nil {
			t.Fatal(err)
		}
		testdb.MustExec(t, tg.DB, `INSERT INTO a (id) VALUES (1)`)
		var touched sql.NullString
		if err := tg.DB.QueryRow(`SELECT touched FROM a`).Scan(&touched); err != nil || !touched.Valid {
			t.Fatalf("the trigger did not fire: %v %v", touched, err)
		}
	})
}

func TestSQLiteTriggerWithoutStatementBeginFailsLoudly(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Name != "sqlite" {
			t.Skip("SQLite-specific")
		}
		fsys := fstest.MapFS{"1_trigger.sql": file(`CREATE TABLE a (id INT, touched TEXT);
CREATE TRIGGER a_touch AFTER INSERT ON a BEGIN
  UPDATE a SET touched = 'yes' WHERE id = NEW.id;
END;`, "DROP TABLE a;")}
		_, err := newMigrator(t, tg, fsys).Up(context.Background(), 0)
		if err == nil {
			t.Fatal("a split trigger body must fail, not half-apply")
		}
		if tableExists(t, tg, "a") {
			t.Fatal("the failed migration must roll back its CREATE TABLE")
		}
	})
}

func TestCockroachRollsBackDDLWhenAutocommitBeforeDDLIsOff(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		if tg.Name != "cockroachdb" {
			t.Skip("CockroachDB-only setting")
		}
		u, err := url.Parse(tg.URL)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("autocommit_before_ddl", "false")
		u.RawQuery = q.Encode()
		db, d, err := dburl.Open(u.String())
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		fsys := fstest.MapFS{"1_a.sql": file("CREATE TABLE a (id INT);\nCREATE TABLE broken (id INT;", "DROP TABLE a;")}
		m, err := migrate.New(db, d, fsys, migrate.Config{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.Up(context.Background(), 0)
		var me *migrate.MigrationError
		if !errors.As(err, &me) || me.Partial {
			t.Fatalf("with autocommit_before_ddl=false the failure must not be reported as partial: %v", err)
		}
		if tableExists(t, tg, "a") {
			t.Fatal("statement 1 must be rolled back with the failed migration")
		}
	})
}
