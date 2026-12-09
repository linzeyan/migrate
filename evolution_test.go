package migrate_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/internal/testdb"
)

type sqlFor struct {
	addCol      func(table, col string) string
	dropIndex   func(name, table string) string
	renameCol   func(table, from, to string) string
	widenEmail  []string
	narrowEmail []string
	firstName   string
	lastName    string
	fullName    string
	cents       string
}

func evolutionSQL(tg testdb.Target) sqlFor {
	s := sqlFor{
		addCol:      func(t, c string) string { return "ALTER TABLE " + t + " ADD COLUMN " + c },
		dropIndex:   func(n, _ string) string { return "DROP INDEX " + n },
		renameCol:   func(t, f, to string) string { return "ALTER TABLE " + t + " RENAME COLUMN " + f + " TO " + to },
		widenEmail:  []string{"ALTER TABLE users ALTER COLUMN email TYPE VARCHAR(255)"},
		narrowEmail: []string{"ALTER TABLE users ALTER COLUMN email TYPE VARCHAR(100)"},
		firstName:   "split_part(full_name, ' ', 1)",
		lastName:    "substr(full_name, strpos(full_name, ' ') + 1)",
		fullName:    "concat(first_name, ' ', last_name)",
		cents:       "CAST(ROUND(amount * 100) AS INT)",
	}
	switch tg.Dialect.Family() {
	case "mysql":
		s.dropIndex = func(n, t string) string { return "DROP INDEX " + n + " ON " + t }
		s.widenEmail = []string{"ALTER TABLE users MODIFY email VARCHAR(255)"}
		s.narrowEmail = []string{"ALTER TABLE users MODIFY email VARCHAR(100)"}
		s.firstName = "SUBSTRING_INDEX(full_name, ' ', 1)"
		s.lastName = "SUBSTRING(full_name, LOCATE(' ', full_name) + 1)"
		s.cents = "ROUND(amount * 100)"
	case "sqlserver":
		s.addCol = func(t, c string) string { return "ALTER TABLE " + t + " ADD " + c }
		s.dropIndex = func(n, t string) string { return "DROP INDEX " + n + " ON " + t }
		s.renameCol = func(t, f, to string) string { return "EXEC sp_rename '" + t + "." + f + "', '" + to + "', 'COLUMN'" }
		s.widenEmail = []string{"ALTER TABLE users ALTER COLUMN email VARCHAR(255)"}
		s.narrowEmail = []string{"ALTER TABLE users ALTER COLUMN email VARCHAR(100)"}
		s.firstName = "LEFT(full_name, CHARINDEX(' ', full_name) - 1)"
		s.lastName = "SUBSTRING(full_name, CHARINDEX(' ', full_name) + 1, 100)"
		s.cents = "CAST(ROUND(amount * 100, 0) AS INT)"
	case "sqlite":
		s.widenEmail = []string{
			"CREATE TABLE users_new (id INT PRIMARY KEY, full_name VARCHAR(100) NOT NULL, email VARCHAR(255))",
			"INSERT INTO users_new (id, full_name, email) SELECT id, full_name, email FROM users",
			"DROP TABLE users",
			"ALTER TABLE users_new RENAME TO users",
		}
		s.narrowEmail = nil
		s.firstName = "substr(full_name, 1, instr(full_name, ' ') - 1)"
		s.lastName = "substr(full_name, instr(full_name, ' ') + 1)"
		s.fullName = "first_name || ' ' || last_name"
	}
	if tg.Name == "cockroachdb" {
		s.narrowEmail = nil
	}
	return s
}

func sqlFile(tg testdb.Target, up, down []string) *fstest.MapFile {
	join := func(stmts []string) string {
		var b strings.Builder
		for _, st := range stmts {
			b.WriteString(st + ";" + stmtSep(tg))
		}
		return b.String()
	}
	return &fstest.MapFile{Data: []byte("-- +migrate Up\n" + join(up) + "-- +migrate Down\n" + join(down))}
}

func evolutionFiles(tg testdb.Target, brokenV5 bool) fstest.MapFS {
	s := evolutionSQL(tg)
	v2up := append(append([]string{}, s.widenEmail...),
		s.addCol("users", "phone VARCHAR(20)"),
		"CREATE INDEX users_email ON users (email)")
	v2down := append([]string{s.dropIndex("users_email", "users"), "ALTER TABLE users DROP COLUMN phone"}, s.narrowEmail...)
	contactIndex := "CREATE INDEX user_contacts_value ON user_contacts (kind, contact)"
	if brokenV5 {
		contactIndex = "CREATE UNIQUE INDEX user_contacts_value ON user_contacts (kind, contact)"
	}
	return fstest.MapFS{
		"20260101000000_create_users_orders.sql": sqlFile(tg, []string{
			"CREATE TABLE users (id INT PRIMARY KEY, full_name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL REFERENCES users (id), amount_cents INT NOT NULL, note VARCHAR(50))",
		}, []string{"DROP TABLE orders", "DROP TABLE users"}),
		"20260201000000_widen_email_add_phone.sql": sqlFile(tg, v2up, v2down),
		"20260301000000_tags_rename_note.sql": sqlFile(tg, []string{
			"CREATE TABLE tags (id INT PRIMARY KEY, order_id INT NOT NULL REFERENCES orders (id), label VARCHAR(30) NOT NULL)",
			s.renameCol("orders", "note", "memo"),
		}, []string{s.renameCol("orders", "memo", "note"), "DROP TABLE tags"}),
		"20260401000000_split_name_amount_decimal.sql": sqlFile(tg, []string{
			s.addCol("users", "first_name VARCHAR(50)"),
			s.addCol("users", "last_name VARCHAR(50)"),
			"UPDATE users SET first_name = " + s.firstName + ", last_name = " + s.lastName,
			"ALTER TABLE users DROP COLUMN full_name",
			s.addCol("orders", "amount DECIMAL(12,2)"),
			"UPDATE orders SET amount = amount_cents / 100.0",
			"ALTER TABLE orders DROP COLUMN amount_cents",
		}, []string{
			s.addCol("users", "full_name VARCHAR(100)"),
			"UPDATE users SET full_name = " + s.fullName,
			"ALTER TABLE users DROP COLUMN first_name",
			"ALTER TABLE users DROP COLUMN last_name",
			s.addCol("orders", "amount_cents INT"),
			"UPDATE orders SET amount_cents = " + s.cents,
			"ALTER TABLE orders DROP COLUMN amount",
		}),
		"20260501000000_move_contacts.sql": sqlFile(tg, []string{
			"CREATE TABLE user_contacts (user_id INT NOT NULL REFERENCES users (id), kind VARCHAR(10) NOT NULL, contact VARCHAR(255) NOT NULL, PRIMARY KEY (user_id, kind))",
			"INSERT INTO user_contacts (user_id, kind, contact) SELECT id, 'email', email FROM users WHERE email IS NOT NULL",
			"INSERT INTO user_contacts (user_id, kind, contact) SELECT id, 'phone', phone FROM users WHERE phone IS NOT NULL",
			contactIndex,
			s.dropIndex("users_email", "users"),
			"ALTER TABLE users DROP COLUMN email",
			"ALTER TABLE users DROP COLUMN phone",
		}, []string{
			s.addCol("users", "email VARCHAR(255)"),
			s.addCol("users", "phone VARCHAR(20)"),
			"UPDATE users SET email = (SELECT contact FROM user_contacts c WHERE c.user_id = users.id AND c.kind = 'email')",
			"UPDATE users SET phone = (SELECT contact FROM user_contacts c WHERE c.user_id = users.id AND c.kind = 'phone')",
			"CREATE INDEX users_email ON users (email)",
			"DROP TABLE user_contacts",
		}),
	}
}

func dump(t *testing.T, tg testdb.Target, q string) string {
	t.Helper()
	rows, err := tg.DB.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		for i := range vals {
			vals[i] = new(any)
		}
		if err := rows.Scan(vals...); err != nil {
			t.Fatal(err)
		}
		var cells []string
		for _, v := range vals {
			switch x := (*v.(*any)).(type) {
			case nil:
				cells = append(cells, "NULL")
			case []byte:
				cells = append(cells, string(x))
			default:
				cells = append(cells, fmt.Sprint(x))
			}
		}
		out = append(out, strings.Join(cells, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, "\n")
}

func v3Data(t *testing.T, tg testdb.Target) string {
	return dump(t, tg, `SELECT id, full_name, email, phone FROM users ORDER BY id`) + "\n" +
		dump(t, tg, `SELECT id, user_id, amount_cents, memo FROM orders ORDER BY id`) + "\n" +
		dump(t, tg, `SELECT id, order_id, label FROM tags ORDER BY id`)
}

func checkLatest(t *testing.T, tg testdb.Target) {
	t.Helper()
	if got := dump(t, tg, `SELECT id, first_name, last_name FROM users ORDER BY id`); got != "1|Ada|Lovelace\n2|Alan|Turing\n3|Grace|Brewster Hopper" {
		t.Errorf("names were not split:\n%s", got)
	}
	if got := dump(t, tg, `SELECT user_id, kind, contact FROM user_contacts ORDER BY user_id, kind`); got != "1|email|ada@example.com\n1|phone|0911\n2|email|alan@example.com\n2|phone|0911" {
		t.Errorf("contacts were not moved:\n%s", got)
	}
	var amount float64
	if err := tg.DB.QueryRow(`SELECT amount FROM orders WHERE id = 10`).Scan(&amount); err != nil || math.Abs(amount-19.99) > 1e-9 {
		t.Errorf("amount_cents 1999 must become 19.99: %v %v", amount, err)
	}
	if _, err := tg.DB.Exec(`SELECT email FROM users WHERE 1 = 0`); err == nil {
		t.Error("users.email must be gone")
	}
}

// TestSchemaEvolutionWithAFailedReleaseAndRecovery walks a project through
// three released versions with data in the tables, then a release of two
// migrations whose second one fails half way on real data, a rollback, the
// fix, and a full down/up round trip that must preserve the data.
func TestSchemaEvolutionWithAFailedReleaseAndRecovery(t *testing.T) {
	testdb.Each(t, func(t *testing.T, tg testdb.Target) {
		ctx := context.Background()
		fsys := evolutionFiles(tg, true)
		released := fstest.MapFS{}
		for name, f := range fsys {
			if name < "20260400000000" {
				released[name] = f
			}
		}
		if res, err := newMigrator(t, tg, released).Up(ctx, 0); err != nil || len(res) != 3 {
			t.Fatalf("up to the third version: %v %v", versions(res), err)
		}
		for _, q := range []string{
			`INSERT INTO users (id, full_name, email, phone) VALUES (1, 'Ada Lovelace', 'ada@example.com', '0911')`,
			`INSERT INTO users (id, full_name, email, phone) VALUES (2, 'Alan Turing', 'alan@example.com', '0911')`,
			`INSERT INTO users (id, full_name, email, phone) VALUES (3, 'Grace Brewster Hopper', NULL, NULL)`,
			`INSERT INTO orders (id, user_id, amount_cents, memo) VALUES (10, 1, 1999, 'first')`,
			`INSERT INTO orders (id, user_id, amount_cents, memo) VALUES (11, 2, 250, NULL)`,
			`INSERT INTO tags (id, order_id, label) VALUES (100, 10, 'gift')`,
		} {
			testdb.MustExec(t, tg.DB, q)
		}
		v3 := v3Data(t, tg)

		res, err := newMigrator(t, tg, fsys).Up(ctx, 0)
		var me *migrate.MigrationError
		if !errors.As(err, &me) || me.Version != 20260501000000 || me.Statement != 4 || me.Total != 7 {
			t.Fatalf("the duplicate phone must fail statement 4 of 7 in the contacts migration: %v %v", versions(res), err)
		}
		if !eq(versions(res), []int64{20260401000000}) {
			t.Fatalf("the migration before the failure stays applied: %v", versions(res))
		}
		if nonTransactionalDDL(tg) {
			if !me.Partial {
				t.Fatalf("statements 1-3 were committed implicitly and the error must say so: %v", err)
			}
			testdb.MustExec(t, tg.DB, `DROP TABLE user_contacts`)
		} else if me.Partial || tableExists(t, tg, "user_contacts") {
			t.Fatalf("the failed migration must be rolled back completely: partial=%v", me.Partial)
		}
		if got := dump(t, tg, `SELECT id, email, phone FROM users ORDER BY id`); got != "1|ada@example.com|0911\n2|alan@example.com|0911\n3|NULL|NULL" {
			t.Fatalf("the failed migration must leave users.email and phone as they were:\n%s", got)
		}

		if res, err := newMigrator(t, tg, fsys).Rollback(ctx, 0); err != nil || !eq(versions(res), []int64{20260401000000}) {
			t.Fatalf("rollback of the half-applied release: %v %v", versions(res), err)
		}
		if got := v3Data(t, tg); got != v3 {
			t.Fatalf("after rollback the third version's data must be back:\nwant\n%s\ngot\n%s", v3, got)
		}

		fixed := evolutionFiles(tg, false)
		if res, err := newMigrator(t, tg, fixed).Up(ctx, 0); err != nil || len(res) != 2 {
			t.Fatalf("after fixing the file up must apply both migrations: %v %v", versions(res), err)
		}
		checkLatest(t, tg)

		if res, err := newMigrator(t, tg, fixed).Rollback(ctx, 0); err != nil || len(res) != 2 {
			t.Fatalf("rollback of the fixed release: %v %v", versions(res), err)
		}
		if got := v3Data(t, tg); got != v3 {
			t.Fatalf("down must restore the data exactly:\nwant\n%s\ngot\n%s", v3, got)
		}
		if res, err := newMigrator(t, tg, fixed).Up(ctx, 0); err != nil || len(res) != 2 {
			t.Fatalf("second up: %v %v", versions(res), err)
		}
		checkLatest(t, tg)
		rows, err := newMigrator(t, tg, fixed).Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.State != migrate.Applied {
				t.Errorf("%d is %v, want applied", r.Version, r.State)
			}
		}
	})
}
