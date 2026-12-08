package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/linzeyan/migrate"
)

func TestUsageErrorsExitWithTwo(t *testing.T) {
	db := "sqlite://" + filepath.Join(t.TempDir(), "x.db")
	schema := filepath.Join(t.TempDir(), "s.sql")
	_ = os.WriteFile(schema, []byte("CREATE TABLE a (id INT);"), 0o644)
	cases := map[string][]string{
		"no command":        {},
		"unknown command":   {"migrat"},
		"unknown flag":      {"up", "--databse", db},
		"negative step":     {"up", "--step", "-1", "--database", db},
		"stray argument":    {"up", "extra", "--database", db},
		"make without name": {"make"},
		"diff both targets": {"diff", "x", "--schema", schema, "--to", db, "--database", db},
		"diff no target":    {"diff", "x", "--database", db},
		"diff engine mix":   {"diff", "x", "--to", db, "--dev-url", "postgres://localhost/dev"},
	}
	for name, args := range cases {
		t.Setenv("DATABASE_URL", "")
		if code, _, stderr := runCLI(t, args...); code != 2 {
			t.Errorf("%s: exit %d, stderr %q", name, code, stderr)
		}
	}
	t.Setenv("DATABASE_URL", "")
	if code, _, stderr := runCLI(t, "up", "--dir", t.TempDir()); code != 2 || !strings.Contains(stderr, "DATABASE_URL") {
		t.Errorf("missing database must name DATABASE_URL: %d %q", code, stderr)
	}
}

func TestFlagOverridesEnvironment(t *testing.T) {
	dir := t.TempDir()
	envDB := filepath.Join(t.TempDir(), "env.db")
	flagDB := filepath.Join(t.TempDir(), "flag.db")
	_ = os.WriteFile(filepath.Join(dir, "1_a.sql"), []byte("-- +migrate Up\nCREATE TABLE a (id INT);\n"), 0o644)
	t.Setenv("DATABASE_URL", "sqlite://"+envDB)
	t.Setenv("MIGRATIONS_DIR", dir)
	if code, _, stderr := runCLI(t, "up", "--database", "sqlite://"+flagDB); code != 0 {
		t.Fatalf("up: %d %q", code, stderr)
	}
	if _, err := os.Stat(flagDB); err != nil {
		t.Fatal("--database must win over $DATABASE_URL")
	}
	if _, err := os.Stat(envDB); err == nil {
		t.Fatal("$DATABASE_URL was used although --database was given")
	}
}

func TestMissingAndEmptyMigrationsDir(t *testing.T) {
	db := "sqlite://" + filepath.Join(t.TempDir(), "x.db")
	code, _, stderr := runCLI(t, "up", "--database", db, "--dir", filepath.Join(t.TempDir(), "nope"))
	if code != 1 || !strings.Contains(stderr, "migrations directory") {
		t.Errorf("missing dir: %d %q", code, stderr)
	}
	code, out, _ := runCLI(t, "status", "--database", db, "--dir", t.TempDir())
	if code != 0 || !strings.Contains(out, "no migrations") {
		t.Errorf("empty dir: %d %q", code, out)
	}
}

func TestCustomBinaryWithOnlyGoMigrations(t *testing.T) {
	db := "sqlite://" + filepath.Join(t.TempDir(), "x.db")
	opts := Options{Go: []migrate.GoMigration{{
		Version: 1, Name: "create_a",
		Up: func(ctx context.Context, e migrate.Execer) error {
			_, err := e.ExecContext(ctx, `CREATE TABLE a (id INT)`)
			return err
		},
	}}}
	var out, errOut bytes.Buffer
	code := Run(context.Background(), opts, []string{"up", "--database", db, "--dir", filepath.Join(t.TempDir(), "none")}, &out, &errOut)
	if code != 0 || !strings.Contains(out.String(), "1_create_a") {
		t.Fatalf("a binary with only Go migrations must not need a migrations directory: %d %q %q", code, out.String(), errOut.String())
	}
}

func TestStatusShowsGolangMigrateHint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "x.db")
	_ = os.WriteFile(filepath.Join(dir, "1_init.up.sql"), []byte("CREATE TABLE a (id INT);"), 0o644)
	code, _, stderr := runCLI(t, "status", "--database", "sqlite://"+path, "--dir", dir)
	if code != 1 || !strings.Contains(stderr, "golang-migrate") {
		t.Fatalf("pointing migrate at a golang-migrate directory must say so: %d %q", code, stderr)
	}
}
