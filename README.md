# <img src="site/migrate.svg" width="36" height="36" alt=""> migrate

Versioned SQL migrations for Go: a library you embed and a CLI you run.
It borrows the parts of Laravel and EF Core migrations that make day-to-day
work pleasant — batches, `status`, `make`, `fresh`, migrations generated from
a schema diff — and has no "dirty" state to clean up by hand.

| | PostgreSQL | CockroachDB | MySQL / MariaDB | TiDB | SQL Server | SQLite |
|---|---|---|---|---|---|---|
| SQL and Go migrations | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Failed migration fully rolled back | ✓ | DML only ¹ ³ | DML only ¹ | DML only ¹ | ✓ | ✓ |
| `migrate diff` | ✓ | ✓ | ✓ | ✓ | — ² | ✓ |

¹ These engines commit DDL implicitly; the error says which statements may
already be applied. ² The diff engine (Atlas, open-source edition) has no
SQL Server driver. ³ CockroachDB commits the transaction before DDL by
default; add `autocommit_before_ddl=false` to the URL to roll DDL back as
well.

CockroachDB has no advisory locks, so runners take a lease on a row in a
`<table>_lock` table that migrate creates next to the history table. TiDB
accepts `CHECK` constraints but ignores them unless
`tidb_enable_check_constraint` is on.

## Install

```sh
go install github.com/linzeyan/migrate/cmd/migrate@latest

brew install linzeyan/tools/migrate            # macOS, Linux

scoop bucket add linzeyan https://github.com/linzeyan/homebrew-tools
scoop install linzeyan/migrate                 # Windows
```

Or download a single binary for macOS, Linux or Windows from the
[latest release](https://github.com/linzeyan/migrate/releases/latest).
Site: <https://linzeyan.github.io/migrate/>.

## Write a migration

```sh
migrate make create_users
# created migrations/20261208120000_create_users.sql
```

```sql
-- +migrate Up
CREATE TABLE users (
    id    BIGSERIAL PRIMARY KEY,
    email TEXT NOT NULL UNIQUE
);

-- +migrate Down
DROP TABLE users;
```

- The version is the UTC time the file was made, so branches do not collide.
- Statements are split on a `;` at the end of a line, ignoring semicolons
  inside strings, quoted identifiers, `/* */` comments and PostgreSQL `$$`
  bodies. Bodies with bare semicolons inside — `BEGIN … END` in SQLite and
  MySQL triggers or procedures — go between `-- +migrate StatementBegin` and
  `-- +migrate StatementEnd`. A string or comment left open is a parse error.
- SQL Server files are split on `GO` lines instead, like `sqlcmd`.
- Each migration runs in one transaction. Add `-- +migrate NoTransaction`
  inside a section for statements that cannot, such as
  `CREATE INDEX CONCURRENTLY`.
- A file without a Down section cannot be rolled back; `rollback` refuses it
  before touching anything.

## Run it

```sh
export DATABASE_URL=postgres://app:secret@localhost:5432/app?sslmode=disable
# mysql://app:secret@localhost:3306/app          (MySQL and MariaDB)
# cockroachdb://                                  (same form as postgres://)
# tidb://                                         (same form as mysql://)
# sqlserver://app:secret@localhost:1433?database=app
# sqlite:///absolute/path/app.db, sqlite://relative/app.db

migrate up                # apply everything pending, as one batch
migrate status            # what ran, in which batch, what is pending
migrate rollback          # revert the last batch
migrate rollback --step 2 # revert the last two migrations
migrate redo              # revert and re-apply the last migration
migrate validate          # exit 1 if an applied file changed or is gone
migrate reset --force     # revert everything
migrate refresh --force   # reset, then up
migrate fresh --force     # drop every table, then up
```

```text
VERSION         NAME          STATE                   BATCH  APPLIED AT
20261201090000  create_users  applied                 1      2026-12-01 17:00:02
20261202080000  add_tags      pending (out of order)
20261203101500  add_posts     applied (modified)      2      2026-12-03 18:15:40
20261208120000  add_comments  pending

2 applied, 2 pending
```

Every command takes `--database`, `--dir` (default `migrations`, or
`$MIGRATIONS_DIR`) and `--table` (default `schema_migrations`, or
`$MIGRATIONS_TABLE`).

### What happens when a migration fails

```text
migrate: up 20261208120000_add_comments: statement 2 of 3: ERROR: relation "post" does not exist (SQLSTATE 42P01)
  ALTER TABLE post ADD COLUMN comment_count INT NOT NULL DEFAULT 0;
```

The migration's transaction is rolled back and nothing is recorded. Fix the
file and run `migrate up` again — there is no dirty flag and no `force`.

Two processes running `up` at the same time (say, two replicas starting)
take turns on a database lock; each migration still runs exactly once.

### See the SQL first, or hand it to a DBA

```sh
migrate up --dry-run          # print what up would run; nothing is executed
migrate rollback --dry-run    # same for rollback (takes --step)

# a script for someone who runs SQL by hand, no database connection needed
migrate script --dialect postgres > release.sql
migrate script --dialect mysql --from 20261201090000 --to 20261208120000 > release.sql
psql -v ON_ERROR_STOP=1 -f release.sql   # or mysql, sqlcmd -b, sqlite3 -bail, cockroach sql
```

The script wraps each migration in its own transaction (unless it is
`notransaction`) together with its row in the history table, so `migrate
status` afterwards shows exactly what ran, as one batch. `--from` is
exclusive, `--to` inclusive; with no `--database`, `--dialect` names the
engine. A Go migration has no SQL to print, so `script` refuses a range that
contains one. Run the script with a client that stops at the first error.

## Generate a migration from a schema diff

Keep the schema you want in a plain SQL file, or change a dev database by
hand, and let `migrate diff` write the migration — Up and Down — that gets
there from what your existing migrations build:

```sh
# desired schema from a file
migrate diff add_posts --schema schema.sql --dev-url postgres://localhost:5433/dev
# desired schema from a database you changed by hand
migrate diff add_posts --to postgres://localhost:5432/app_dev --dev-url postgres://localhost:5433/dev
```

```sql
-- +migrate Up
ALTER TABLE "users" ADD COLUMN "email" text NOT NULL, ADD CONSTRAINT "users_email_key" UNIQUE ("email");
CREATE TABLE "posts" ("id" bigserial NOT NULL, "user_id" bigint NOT NULL, PRIMARY KEY ("id"), CONSTRAINT "posts_user_id_fkey" FOREIGN KEY ("user_id") REFERENCES "users" ("id") ON UPDATE NO ACTION ON DELETE NO ACTION);

-- +migrate Down
ALTER TABLE "users" DROP COLUMN "email";
DROP TABLE "posts";
```

`--dev-url` (or `$DEV_DATABASE_URL`) is a database of the same engine and
version where `diff` replays your migrations in a scratch schema it creates
and drops; a throwaway container is ideal. SQLite needs none. Review the file
before you commit it: a diff knows structure, not intent — a renamed column
shows up as drop and add.

Only tables, columns, indexes, keys and checks are compared. Views,
functions, procedures, triggers and events that exist on one side only are
printed as warnings for you to write by hand; when they exist on both sides
their definitions are not compared.

## Use it as a library

```go
package main

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"
	"log"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/linzeyan/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	// The migration files must sit in the root of the fs.FS.
	sub, _ := fs.Sub(files, "migrations")

	m, err := migrate.New(db, migrate.Postgres, sub, migrate.Config{Log: os.Stdout})
	if err != nil {
		log.Fatal(err) // a malformed file is reported here, before touching the database
	}
	if _, err := m.Up(context.Background(), 0); err != nil {
		log.Fatal(err)
	}
}
```

### Migrations written in Go

For changes SQL cannot express well, such as a backfill with application
logic, write a Go migration. It shares versions, batches and the history table
with the .sql files and runs in a transaction unless `NoTransaction` is set.

```go
var backfillSlugs = migrate.GoMigration{
	Version: 20261208130000,
	Name:    "backfill_slugs",
	Up: func(ctx context.Context, db migrate.Execer) error {
		_, err := db.ExecContext(ctx, `UPDATE posts SET slug = lower(title) WHERE slug IS NULL`)
		return err
	},
	// Down left nil: this migration cannot be rolled back.
}

m, err := migrate.New(db, migrate.Postgres, sub, migrate.Config{Go: []migrate.GoMigration{backfillSlugs}})
```

Go migrations must be compiled in, so the stock `migrate` binary cannot run
them; build your own CLI (next section) and pass them in `cli.Options.Go`.

### Your own CLI with embedded migrations

```go
package main

import (
	"embed"
	"io/fs"
	"os"

	"github.com/linzeyan/migrate/cli"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	sub, _ := fs.Sub(files, "migrations")
	// Same commands as the migrate binary; migrations come from the binary itself.
	os.Exit(cli.Main(cli.Options{FS: sub}))
}
```

## Development

```sh
make setup   # tools (mise) and git hooks
make test    # SQLite in process; every server engine in a throwaway container
make check   # lint + test, what CI runs
```

## License

Apache-2.0
