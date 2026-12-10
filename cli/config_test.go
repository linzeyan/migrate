package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate"
	"github.com/linzeyan/migrate/dburl"
)

func writeConfig(t *testing.T, dir, body string) string {
	t.Helper()
	path := filepath.Join(dir, "migrate.toml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"DATABASE_URL", "MIGRATIONS_DIR", "MIGRATIONS_TABLE", "DEV_DATABASE_URL",
		"SYNC_SOURCE_URL", "SYNC_TARGET_URL", "MIGRATE_CONFIG", "MIGRATE_ENV"} {
		t.Setenv(k, "")
	}
}

// TestConfigPrecedence: a flag beats its environment variable, which beats
// [env.NAME], which beats the top level of the file, which beats the
// built-in default.
func TestConfigPrecedence(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	writeConfig(t, dir, `
database = "sqlite://top.db"
table = "top_table"
dir = "top_dir"
[env.prod]
database = "sqlite://prod.db"
`)
	resolve := func(args ...string) globals {
		t.Helper()
		g := globals{dir: "migrations"}
		set := map[string]bool{}
		var cfg, env string
		for i := 0; i < len(args); i += 2 {
			switch args[i] {
			case "--env":
				env = args[i+1]
			case "--database":
				g.database = args[i+1]
				set["database"] = true
			}
		}
		if err := applyConfig(&g, set, cfg, env); err != nil {
			t.Fatal(err)
		}
		return g
	}
	if g := resolve(); g.database != "sqlite://top.db" || g.table != "top_table" || g.dir != "top_dir" {
		t.Fatalf("top level: %+v", g)
	}
	if g := resolve("--env", "prod"); g.database != "sqlite://prod.db" || g.table != "top_table" {
		t.Fatalf("[env.prod] overlays the top level: %+v", g)
	}
	t.Setenv("MIGRATE_ENV", "prod")
	if g := resolve(); g.database != "sqlite://prod.db" {
		t.Fatalf("MIGRATE_ENV picks the env: %+v", g)
	}
	t.Setenv("DATABASE_URL", "sqlite://env.db")
	if g := resolve(); g.database != "sqlite://env.db" {
		t.Fatalf("DATABASE_URL beats the file: %+v", g)
	}
	if g := resolve("--database", "sqlite://flag.db"); g.database != "sqlite://flag.db" {
		t.Fatalf("the flag beats everything: %+v", g)
	}
	if err := os.Remove(filepath.Join(dir, "migrate.toml")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MIGRATE_ENV", "")
	t.Setenv("DATABASE_URL", "")
	if g := resolve(); g.database != "" || g.dir != "migrations" || g.table != "" {
		t.Fatalf("no file: the defaults: %+v", g)
	}
}

func TestConfigExpandsVariablesAndResolvesPathsFromTheFile(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	path := writeConfig(t, dir, `
database = "postgres://app:${CFG_TEST_PW}@h:5432/app"
dir = "db/migrations"
[sync.default]
source = "mysql://r:${CFG_TEST_PW}@h:3306/s"
target = "sqlite:///abs.db"
tables = ["a", "b"]
batch = 50
names = "convention"
once = true
copy_only = true
types = { "a.x" = "bigint", "a.y" = "text" }
`)
	t.Setenv("CFG_TEST_PW", "p@ss word")
	g := globals{dir: "migrations", job: "default", batch: 1000, names: "keep", types: map[string]string{"a.y": "varchar(10)"}}
	if err := applyConfig(&g, map[string]bool{}, path, ""); err != nil {
		t.Fatal(err)
	}
	want := globals{
		database: "postgres://app:p@ss word@h:5432/app", dir: filepath.Join(dir, "db/migrations"),
		job: "default", source: "mysql://r:p@ss word@h:3306/s", target: "sqlite:///abs.db",
		tables: "a,b", batch: 50, names: "convention", once: true, copyOnly: true,
	}
	if g.database != want.database || g.dir != want.dir || g.source != want.source || g.target != want.target ||
		g.tables != want.tables || g.batch != want.batch || g.names != want.names || !g.once || !g.copyOnly {
		t.Fatalf("got %+v\nwant %+v", g, want)
	}
	if g.types["a.x"] != "bigint" || g.types["a.y"] != "varchar(10)" {
		t.Fatalf("--type on the command line beats the file per column: %v", g.types)
	}

	g = globals{dir: "migrations", job: "other", batch: 1000}
	if err := applyConfig(&g, map[string]bool{}, path, ""); err != nil {
		t.Fatal(err)
	}
	if g.source != "" || g.batch != 1000 {
		t.Fatalf("another --job takes nothing from [sync.default]: %+v", g)
	}
}

func TestConfigErrorsNameTheProblem(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	cases := []struct {
		body, env, want string
		code            int
	}{
		{`database = "postgres://${CFG_UNSET_VAR}@h/db"`, "", "${CFG_UNSET_VAR} is not set", 1},
		{"databse = \"x\"\n[sync.default]\nsorce = \"y\"", "", "unknown keys databse, sync.default.sorce", 1},
		{"[env.prod]\n[env.dev]", "qa", "has no [env.qa]; it has: dev, prod", 2},
		{"database = ", "", "config:", 1},
		{"batch = 5", "", "unknown keys batch", 1},
	}
	for _, c := range cases {
		writeConfig(t, dir, c.body)
		args := []string{"status"}
		if c.env != "" {
			args = append(args, "--env", c.env)
		}
		code, _, stderr := runCLI(t, args...)
		if code != c.code || !strings.Contains(stderr, c.want) {
			t.Errorf("%q: code %d, stderr %q; want %d and %q", c.body, code, stderr, c.code, c.want)
		}
	}
	code, _, stderr := runCLI(t, "status", "--config", filepath.Join(dir, "missing.toml"))
	if code != 1 || !strings.Contains(stderr, "missing.toml") {
		t.Errorf("a --config that does not exist: %d %q", code, stderr)
	}
	if err := os.Remove(filepath.Join(dir, "migrate.toml")); err != nil {
		t.Fatal(err)
	}
	code, _, stderr = runCLI(t, "status", "--env", "prod")
	if code != 2 || !strings.Contains(stderr, "--env prod needs a config file") {
		t.Errorf("--env without a file: %d %q", code, stderr)
	}
}

// TestConfigRunsCommandsWithoutFlags is the point of the file: with it in
// place, "migrate up" and "migrate sync" need no flags.
func TestConfigRunsCommandsWithoutFlags(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll("migrations", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("migrations/1_users.sql", []byte("-- +migrate Up\nCREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\nINSERT INTO users VALUES (1, 'ada');\n-- +migrate Down\nDROP TABLE users;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeConfig(t, dir, `
database = "sqlite://app.db"
[sync.default]
source = "sqlite://app.db"
target = "sqlite://copy.db"
copy_only = true
`)
	if code, out, stderr := runCLI(t, "up"); code != 0 || !strings.Contains(out, "1_users") {
		t.Fatalf("up: %d %q %q", code, out, stderr)
	}
	if code, out, stderr := runCLI(t, "sync"); code != 0 || out != "users: copied 1 rows\n" {
		t.Fatalf("sync: %d %q %q", code, out, stderr)
	}
}

func TestExampleConfigIsValid(t *testing.T) {
	clearEnv(t)
	for _, v := range []string{"DB_PASSWORD", "PROD_DB_PASSWORD", "STAGING_DB_PASSWORD", "SOURCE_PASSWORD", "MSSQL_PASSWORD"} {
		t.Setenv(v, "secret")
	}
	c, err := loadConfig("../examples/migrate.toml", "prod")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(c.Database, "db.internal") || len(c.sync) != 2 || c.sync["default"].Types["users.age"] != "smallint" || !c.sync["reports"].Once {
		t.Fatalf("%+v", c)
	}
	d := c.sync["default"]
	if d.Rename["users.fname"] != "first_name" || len(d.Columns["users"]) != 4 || d.Where["orders"] == "" || d.Add["orders.region"].Expr != "'eu'" {
		t.Fatalf("rename, columns, where and add: %+v", d)
	}
}

func TestLintCommand(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("1_a.sql", "-- +migrate Up\nCREATE TABLE a (id INT);\n-- +migrate Down\nDROP TABLE a;\n")
	if code, out, stderr := runCLI(t, "lint", "--dir", dir, "--dialect", "postgres"); code != 0 || out != "0 errors, 0 warnings\n" {
		t.Fatalf("clean: %d %q %q", code, out, stderr)
	}
	write("2_b.sql", "-- +migrate Up\nCREATE INDEX CONCURRENTLY i ON a (id);\n")
	code, out, stderr := runCLI(t, "lint", "--dir", dir, "--database", "postgres://h/db")
	if code != 1 || stderr != "migrate: 1 error, 1 warning\n" ||
		out != "2_b.sql: warning: no \"-- +migrate Down\" section, so it cannot be rolled back\n"+
			"2_b.sql: up statement 1: error: CREATE INDEX CONCURRENTLY cannot run inside a transaction; mark the section \"-- +migrate NoTransaction\"\n" {
		t.Fatalf("errors: %d %q %q", code, out, stderr)
	}
	if code, _, stderr := runCLI(t, "lint", "--dir", dir); code != 2 || !strings.Contains(stderr, "lint needs --dialect") {
		t.Fatalf("no dialect: %d %q", code, stderr)
	}
	if code, out, _ := runCLI(t, "lint", "--dir", dir, "--dialect", "sqlite"); code != 0 || !strings.Contains(out, "0 errors, 1 warning") {
		t.Fatalf("CONCURRENTLY is only a PostgreSQL problem: %d %q", code, out)
	}
}

// FuzzMakeName: whatever name is given, make writes one file directly in
// the migrations directory that Load accepts.
func FuzzMakeName(f *testing.F) {
	for _, s := range []string{"create users", "../../etc/passwd", "a/b\\c", "Ünïcode", "x.up", "..", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		dir := t.TempDir()
		path, err := makeFile(dir, name, "-- +migrate Up\n", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		if err != nil {
			return
		}
		if filepath.Dir(path) != dir {
			t.Fatalf("%q was written to %s, outside %s", name, path, dir)
		}
		if _, err := migrate.Load(os.DirFS(dir), migrate.SQLite); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
	})
}

// Rules come from flags and from [sync.JOB]; a flag wins for its key.
func TestSyncRulesFromFlagsAndConfig(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll("migrations", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("migrations/1_users.sql", []byte("-- +migrate Up\nCREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, secret TEXT, kind TEXT);\n"+
		"INSERT INTO users VALUES (1, 'ada', 'x', 'admin'), (2, 'bob', 'y', 'bot');\n-- +migrate Down\nDROP TABLE users;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeConfig(t, dir, `
database = "sqlite://app.db"
[sync.default]
source = "sqlite://app.db"
target = "sqlite://copy.db"
copy_only = true
[sync.default.rename]
users = "people"
[sync.default.columns]
users = ["id", "name", "kind"]
[sync.default.where]
users = "kind = 'nobody'"
[sync.default.add]
"users.origin" = { type = "text", expr = "'file'" }
`)
	if code, out, stderr := runCLI(t, "up"); code != 0 {
		t.Fatalf("up: %d %q %q", code, out, stderr)
	}
	code, out, stderr := runCLI(t, "sync", "--where", "users=kind <> 'bot'", "--add", "users.origin:text='flag'", "--rename", "users.name=full_name")
	if code != 0 || out != "users: copied 1 rows\n" {
		t.Fatalf("sync: %d %q %q", code, out, stderr)
	}
	db, _, err := dburl.Open("sqlite://" + filepath.Join(dir, "copy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var row string
	if err := db.QueryRow(`SELECT id || ',' || full_name || ',' || kind || ',' || origin FROM people`).Scan(&row); err != nil || row != "1,ada,admin,flag" {
		t.Fatalf("people: %q %v", row, err)
	}
	if code, _, stderr := runCLI(t, "sync", "--add", "users.x=1"); code != 2 || !strings.Contains(stderr, "table.column:TYPE=EXPRESSION") {
		t.Fatalf("a malformed --add is a usage error: %d %q", code, stderr)
	}
}

// A config file with values that cannot work is refused when it is read,
// listing every problem, before anything connects.
func TestConfigValuesAreCheckedWhenRead(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	writeConfig(t, dir, `
database = "nosuch://x"
[sync.a]
source = "sqlite://a.db"
target = "sqlite://b.db"
names = "camel"
[sync.a.types]
age = "int"
[sync.a.add]
"t.c" = { expr = "1" }
[sync.a.where]
t = " "
`)
	_, err := loadConfig(filepath.Join(dir, "migrate.toml"), "")
	if err == nil {
		t.Fatal("want an error")
	}
	for _, want := range []string{"database: unsupported", "sync.a.names", `sync.a.types: "age" is not table.column`, `sync.a.add: "t.c" needs type and expr`, `sync.a.where: "t" is empty`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%v\nlacks %q", err, want)
		}
	}
}

// sync check runs the checks and writes nothing.
func TestSyncCheckWritesNothing(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	t.Chdir(dir)
	src, _, err := dburl.Open("sqlite://" + filepath.Join(dir, "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Exec(`CREATE TABLE users (id INTEGER PRIMARY KEY, age TEXT); INSERT INTO users VALUES (1, 'old')`); err != nil {
		t.Fatal(err)
	}
	args := []string{"sync", "check", "--source", "sqlite://a.db", "--target", "sqlite://b.db"}
	if code, out, stderr := runCLI(t, args...); code != 0 || out != "job default: ready to sync\n" {
		t.Fatalf("check: %d %q %q", code, out, stderr)
	}
	if code, _, stderr := runCLI(t, append(args, "--type", "users.age=integer")...); code != 1 || !strings.Contains(stderr, `"old"`) {
		t.Fatalf("a value that would not survive: %d %q", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "b.db")); err == nil {
		dst, _, _ := dburl.Open("sqlite://" + filepath.Join(dir, "b.db"))
		defer dst.Close()
		var n int
		if err := dst.QueryRow(`SELECT COUNT(*) FROM sqlite_master`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("check wrote %d objects to the target (%v)", n, err)
		}
	}
}
