package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/linzeyan/migrate"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := Run(context.Background(), Options{}, args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestMakeKeepsNewFilesAfterExistingOnes(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	p1, err := makeFile(dir, "Create Users!", template, now)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(p1) != "20261208120000_create_users.sql" {
		t.Fatalf("got %s", p1)
	}
	p2, err := makeFile(dir, "add_posts", template, now)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(p2) != "20261208120001_add_posts.sql" {
		t.Fatalf("same-second make must not collide or sort before the first: %s", p2)
	}
	if _, err := makeFile(dir, "!!!", template, now); err == nil {
		t.Fatal("a name with no letters or digits must be rejected")
	}
}

func TestDestructiveCommandsNeedForce(t *testing.T) {
	for _, cmd := range []string{"reset", "refresh", "fresh"} {
		code, _, stderr := runCLI(t, cmd, "--database", "sqlite://"+filepath.Join(t.TempDir(), "x.db"))
		if code != 2 || !strings.Contains(stderr, "--force") {
			t.Errorf("%s without --force: code %d, stderr %q", cmd, code, stderr)
		}
	}
}

func TestEndToEndWithSQLite(t *testing.T) {
	dir := t.TempDir()
	db := "sqlite://" + filepath.Join(t.TempDir(), "app.db")
	if err := os.WriteFile(filepath.Join(dir, "20260101000000_create_users.sql"),
		[]byte("-- +migrate Up\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n-- +migrate Down\nDROP TABLE users;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	flags := []string{"--dir", dir, "--database", db}

	code, out, stderr := runCLI(t, append([]string{"status"}, flags...)...)
	if code != 0 || !strings.Contains(out, "pending") || !strings.Contains(out, "0 applied, 1 pending") {
		t.Fatalf("status before up: %d %q %q", code, out, stderr)
	}
	code, out, stderr = runCLI(t, append([]string{"up"}, flags...)...)
	if code != 0 || !strings.Contains(out, "20260101000000_create_users") {
		t.Fatalf("up: %d %q %q", code, out, stderr)
	}
	code, out, _ = runCLI(t, append([]string{"up"}, flags...)...)
	if code != 0 || !strings.Contains(out, "nothing to migrate") {
		t.Fatalf("second up: %d %q", code, out)
	}
	code, out, _ = runCLI(t, append([]string{"validate"}, flags...)...)
	if code != 0 || strings.TrimSpace(out) != "ok" {
		t.Fatalf("validate: %d %q", code, out)
	}

	if err := os.WriteFile(filepath.Join(dir, "20260101000000_create_users.sql"),
		[]byte("-- +migrate Up\nCREATE TABLE users (id BIGINT PRIMARY KEY);\n-- +migrate Down\nDROP TABLE users;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, _ = runCLI(t, append([]string{"validate"}, flags...)...)
	if code != 1 || !strings.Contains(out, "modified") {
		t.Fatalf("validate must fail on an edited applied file: %d %q", code, out)
	}
	code, out, _ = runCLI(t, append([]string{"rollback"}, flags...)...)
	if code != 0 || !strings.Contains(out, "↓") {
		t.Fatalf("rollback: %d %q", code, out)
	}
}

func TestDiffWritesAMigrationThatUpBringsUpToDate(t *testing.T) {
	dir := t.TempDir()
	db := "sqlite://" + filepath.Join(t.TempDir(), "app.db")
	schema := filepath.Join(t.TempDir(), "schema.sql")
	if err := os.WriteFile(schema, []byte("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	flags := []string{"--dir", dir, "--database", db}

	code, out, stderr := runCLI(t, append([]string{"diff", "create_users", "--schema", schema}, flags...)...)
	if code != 0 || !strings.Contains(out, "created ") {
		t.Fatalf("diff: %d %q %q", code, out, stderr)
	}
	if code, out, stderr = runCLI(t, append([]string{"up"}, flags...)...); code != 0 {
		t.Fatalf("up: %d %q %q", code, out, stderr)
	}
	code, out, _ = runCLI(t, append([]string{"diff", "again", "--to", db}, flags...)...)
	if code != 0 || !strings.Contains(out, "tables are up to date") {
		t.Fatalf("live database matches the migrations, want no new file: %d %q", code, out)
	}
	code, _, stderr = runCLI(t, append([]string{"diff", "x", "--schema", schema, "--dev-url", "sqlserver://sa:x@localhost"}, flags...)...)
	if code != 1 || !strings.Contains(stderr, "does not support SQL Server") {
		t.Fatalf("SQL Server must be refused: %d %q", code, stderr)
	}
}

func TestDryRunAndScriptPrintSQLWithoutRunningIt(t *testing.T) {
	dir := t.TempDir()
	db := "sqlite://" + filepath.Join(t.TempDir(), "app.db")
	for name, body := range map[string]string{
		"20260101000000_a.sql": "-- +migrate Up\nCREATE TABLE a (id INT);\n-- +migrate Down\nDROP TABLE a;\n",
		"20260102000000_b.sql": "-- +migrate Up\nCREATE TABLE b (id INT);\n-- +migrate Down\nDROP TABLE b;\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	flags := []string{"--dir", dir, "--database", db}

	code, out, stderr := runCLI(t, append([]string{"up", "--dry-run", "--step", "1"}, flags...)...)
	if code != 0 || !strings.Contains(out, "CREATE TABLE a (id INT);") || strings.Contains(out, "CREATE TABLE b") {
		t.Fatalf("up --dry-run --step 1 prints only the first migration: %d %q %q", code, out, stderr)
	}
	if _, out, _ = runCLI(t, append([]string{"status"}, flags...)...); !strings.Contains(out, "0 applied, 2 pending") {
		t.Fatalf("a dry run must not apply anything: %q", out)
	}
	if code, out, _ = runCLI(t, append([]string{"rollback", "--dry-run"}, flags...)...); code != 0 || strings.TrimSpace(out) != "-- nothing to do" {
		t.Fatalf("rollback --dry-run with nothing applied: %d %q", code, out)
	}

	code, out, stderr = runCLI(t, "script", "--dir", dir, "--dialect", "postgres", "--from", "20260101000000")
	if code != 0 || strings.Contains(out, "CREATE TABLE a") || !strings.Contains(out, "CREATE TABLE b (id INT);") ||
		!strings.Contains(out, "CREATE TABLE IF NOT EXISTS schema_migrations") {
		t.Fatalf("script --from skips the versions up to it: %d %q %q", code, out, stderr)
	}
	if code, _, stderr = runCLI(t, "script", "--dir", dir); code != 2 || !strings.Contains(stderr, "--dialect") {
		t.Fatalf("script without a dialect is a usage error: %d %q", code, stderr)
	}
	if code, _, stderr = runCLI(t, "script", "--dir", dir, "--dialect", "postgres", "--from", "20260102000000"); code != 1 || !strings.Contains(stderr, "no migrations") {
		t.Fatalf("an empty range must fail loudly: %d %q", code, stderr)
	}
}

func TestScriptRefusesGoMigrations(t *testing.T) {
	var out, errOut bytes.Buffer
	opts := Options{Go: []migrate.GoMigration{{Version: 1, Name: "backfill", Up: func(context.Context, migrate.Execer) error { return nil }}}}
	code := Run(context.Background(), opts, []string{"script", "--dialect", "sqlite", "--dir", t.TempDir()}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "1_backfill is a Go migration") {
		t.Fatalf("a Go migration has no SQL to hand to a DBA: %d %q", code, errOut.String())
	}
}
