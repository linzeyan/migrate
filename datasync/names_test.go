package datasync

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/dburl"
	"github.com/linzeyan/migrate/internal/testdb"
)

func TestNameStyles(t *testing.T) {
	cases := []struct{ in, snake, pascal string }{
		{"UserAccounts", "user_accounts", "UserAccounts"},
		{"user_accounts", "user_accounts", "UserAccounts"},
		{"firstName", "first_name", "FirstName"},
		{"LAST_NAME", "last_name", "LastName"},
		{"HTTPServer", "http_server", "HttpServer"},
		{"userID", "user_id", "UserId"},
		{"address2", "address2", "Address2"},
		{"e-mail", "e_mail", "EMail"},
		{"Has Space", "has_space", "HasSpace"},
		{"__private", "private", "Private"},
		{"id", "id", "Id"},
		{"名前", "名前", "名前"},
		{"Ünïcode_Straße", "ünïcode_straße", "ÜnïcodeStraße"},
		{"---", "---", "---"},
		{"Cafe\u0301Table", "cafe\u0301_table", "Cafe\u0301Table"},
	}
	for _, c := range cases {
		if got := snakeCase(c.in); got != c.snake {
			t.Errorf("snakeCase(%q) = %q, want %q", c.in, got, c.snake)
		}
		if got := pascalCase(c.in); got != c.pascal {
			t.Errorf("pascalCase(%q) = %q, want %q", c.in, got, c.pascal)
		}
	}
}

var nameCols = []string{"Id", "firstName", "LAST_NAME", "e-mail", "order", "名前", "Has Space"}

func createNamed(t *testing.T, tg testdb.Target) {
	t.Helper()
	f := fam(tg)
	text := map[string]string{"sqlserver": "nvarchar(50)"}[f]
	if text == "" {
		text = "varchar(50)"
	}
	var cols []string
	for i, c := range nameCols {
		typ := text
		if i == 0 {
			typ = "int NOT NULL"
		}
		cols = append(cols, quoteIdent(f, c)+" "+typ)
	}
	exec(t, tg,
		`CREATE TABLE `+quoteIdent(f, "UserAccounts")+` (`+strings.Join(cols, ", ")+`, PRIMARY KEY (`+quoteIdent(f, "Id")+`))`,
		`CREATE TABLE `+quoteIdent(f, "order")+` (`+quoteIdent(f, "select")+` int NOT NULL PRIMARY KEY, `+quoteIdent(f, "Group")+` `+text+`)`)
	n := ""
	if f == "sqlserver" {
		n = "N"
	}
	var vals []string
	for i := range nameCols {
		if i == 0 {
			vals = append(vals, "1")
		} else {
			vals = append(vals, n+"'v"+string([]rune(nameCols[i])[:1])+"'")
		}
	}
	exec(t, tg, `INSERT INTO `+quoteIdent(f, "UserAccounts")+` VALUES (`+strings.Join(vals, ", ")+`)`,
		`INSERT INTO `+quoteIdent(f, "order")+` VALUES (7, 'g')`)
}

func targetTables(t *testing.T, tg testdb.Target) map[string][]string {
	t.Helper()
	ctx := context.Background()
	e, err := open(ctx, tg.DB, tg.Dialect)
	if err != nil {
		t.Fatal(err)
	}
	defer e.conn.Close()
	tables, err := inspect(ctx, e.conn, e.family, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, tb := range tables {
		for _, c := range tb.cols {
			out[tb.name] = append(out[tb.name], c.name)
		}
	}
	return out
}

func TestCopyKeepsNamesAndTheirCase(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		createNamed(t, src)
		if err := copyAll(t, src, dst, 10); err != nil {
			t.Fatal(err)
		}
		got := targetTables(t, dst)
		if !slices.Equal(got["UserAccounts"], nameCols) {
			t.Errorf("UserAccounts columns on the target: %q, want %q", got["UserAccounts"], nameCols)
		}
		if !slices.Equal(got["order"], []string{"select", "Group"}) {
			t.Errorf("order columns on the target: %q", got["order"])
		}
		_, rows := readTable(t, dst, "UserAccounts")
		if len(rows) != 1 || rows[0]["名前"] != "v名" || rows[0]["e-mail"] != "ve" || rows[0]["Has Space"] != "vH" {
			t.Errorf("UserAccounts rows: %v", rows)
		}
	})
}

func TestCopyRenamesToTheTargetConvention(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		createNamed(t, src)
		err := Copy(context.Background(), Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
			TargetDialect: dst.Dialect, Names: NamesConvention})
		if err != nil {
			t.Fatal(err)
		}
		got := targetTables(t, dst)
		users, order := "user_accounts", "order"
		cols := []string{"id", "first_name", "last_name", "e_mail", "order", "名前", "has_space"}
		orderCols := []string{"select", "group"}
		if fam(dst) == "sqlserver" {
			users, order = "UserAccounts", "Order"
			cols = []string{"Id", "FirstName", "LastName", "EMail", "Order", "名前", "HasSpace"}
			orderCols = []string{"Select", "Group"}
		}
		if !slices.Equal(got[users], cols) || !slices.Equal(got[order], orderCols) {
			t.Fatalf("target names: %q", got)
		}
		_, rows := readTable(t, dst, users)
		if len(rows) != 1 || rows[0][cols[5]] != "v名" || rows[0][cols[3]] != "ve" {
			t.Errorf("%s rows: %v", users, rows)
		}
	})
}

func TestCopyRefusesNamesThatCollideOnTheTarget(t *testing.T) {
	for _, d := range engines {
		t.Run("postgres_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "postgres"), testdb.Open(t, d)
			exec(t, src,
				`CREATE TABLE "Users" (id int PRIMARY KEY)`,
				`CREATE TABLE users (id int PRIMARY KEY)`,
				`CREATE TABLE mixed (id int PRIMARY KEY, "ID" int)`,
				`CREATE TABLE camel (id int PRIMARY KEY, "userName" text, user_name text)`,
				`CREATE TABLE `+strings.Repeat("x", 63)+` (id int PRIMARY KEY)`)
			ctx := context.Background()
			run := func(names Names, tables ...string) error {
				return Copy(ctx, Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB,
					TargetDialect: dst.Dialect, Tables: tables, Names: names})
			}

			err := run(NamesKeep, "Users", "users")
			caseInsensitive := d == "sqlite" || d == "sqlserver"
			if caseInsensitive != (err != nil) {
				t.Fatalf("tables differing only in case: %v", err)
			}
			if err != nil && !strings.Contains(err.Error(), `tables Users and users would be the same table`) {
				t.Fatalf("the error must name both tables: %v", err)
			}

			err = run(NamesKeep, "mixed")
			if d != "postgres" && (err == nil || !strings.Contains(err.Error(), "columns id and ID")) {
				t.Fatalf("columns differing only in case are one column on %s: %v", d, err)
			}
			if d == "postgres" && err != nil {
				t.Fatal(err)
			}

			if err := run(NamesConvention, "camel"); err == nil || !strings.Contains(err.Error(), "userName and user_name") {
				t.Fatalf("two names with the same convention form must be refused: %v", err)
			}

			long := strings.Repeat("x", 63)
			err = run(NamesKeep, long)
			if d == "mysql" || d == "mariadb" {
				if err != nil {
					t.Fatalf("63 characters fit MySQL's 64: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}

	src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, "postgres")
	long := strings.Repeat("é", 32)
	exec(t, src, `CREATE TABLE "`+long+`" (id INTEGER PRIMARY KEY)`)
	if err := copyAll(t, src, dst, 10); err == nil || !strings.Contains(err.Error(), "longer than the 63 postgres allows") {
		t.Fatalf("PostgreSQL would cut a 64-byte name short: %v", err)
	}
}

func randName(prefix string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return prefix + hex.EncodeToString(b)
}

// inMixedCaseNamespace moves a server target into a schema (PostgreSQL) or
// database (MySQL, SQL Server) whose name has upper-case letters.
func inMixedCaseNamespace(t *testing.T, tg testdb.Target, prefix string) testdb.Target {
	t.Helper()
	if fam(tg) == "sqlite" {
		return tg
	}
	name := randName(prefix)
	u, err := url.Parse(tg.URL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	switch fam(tg) {
	case "postgres":
		exec(t, tg, `CREATE SCHEMA "`+name+`"`)
		q.Set("search_path", `"`+name+`"`)
	case "mysql":
		exec(t, tg, "CREATE DATABASE `"+name+"`")
		t.Cleanup(func() { _, _ = tg.DB.Exec("DROP DATABASE IF EXISTS `" + name + "`") })
		u.Path = "/" + name
	case "sqlserver":
		exec(t, tg, `CREATE DATABASE [`+name+`]`)
		t.Cleanup(func() {
			_, _ = tg.DB.Exec(`ALTER DATABASE [` + name + `] SET SINGLE_USER WITH ROLLBACK IMMEDIATE`)
			_, _ = tg.DB.Exec(`DROP DATABASE [` + name + `]`)
		})
		q.Set("database", name)
	}
	u.RawQuery = q.Encode()
	db, d, err := dburl.Open(u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	out := tg
	out.DB, out.Dialect, out.URL = db, d, u.String()
	return out
}

func TestCopyBetweenMixedCaseSchemas(t *testing.T) {
	testdb.EachPair(t, engines, func(t *testing.T, src, dst testdb.Target) {
		src, dst = inMixedCaseNamespace(t, src, "SrcData_"), inMixedCaseNamespace(t, dst, "DstData_")
		createNamed(t, src)
		if err := copyAll(t, src, dst, 10); err != nil {
			t.Fatal(err)
		}
		if got := targetTables(t, dst); !slices.Equal(got["UserAccounts"], nameCols) {
			t.Fatalf("names inside a mixed-case schema: %q", got)
		}
	})
}
