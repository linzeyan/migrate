# <img src="site/migrate.svg" width="36" height="36" alt=""> migrate

Versioned SQL migrations for Go: a library you embed and a CLI you run.
It borrows the parts of Laravel and EF Core migrations that make day-to-day
work pleasant — batches, `status`, `make`, `fresh`, migrations generated from
a schema diff — and has no "dirty" state to clean up by hand.

| | PostgreSQL | CockroachDB | MySQL / MariaDB | TiDB | SQL Server | SQLite |
|---|---|---|---|---|---|---|
| SQL and Go migrations | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Failed migration fully rolled back | ✓ | DML only ¹ ² | DML only ¹ | DML only ¹ | ✓ | ✓ |
| `migrate diff` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

¹ These engines commit DDL implicitly; the error says which statements may
already be applied. ² CockroachDB commits the transaction before DDL by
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

### Keep the settings in migrate.toml

Put a `migrate.toml` next to your migrations and the commands need no flags.
[`examples/migrate.toml`](examples/migrate.toml) has every key:

```toml
database = "postgres://app:${DB_PASSWORD}@localhost:5432/app?sslmode=disable"
dir = "migrations"

[env.prod]
database = "postgres://app:${PROD_DB_PASSWORD}@db.internal:5432/app?sslmode=require"

[sync.default]
source = "mysql://repl:${SOURCE_PASSWORD}@mysql.internal:3306/shop"
target = "postgres://app:${DB_PASSWORD}@localhost:5432/shop_copy"
tables = ["users", "orders"]

[sync.default.types]
"users.age" = "smallint"
```

```sh
migrate up                      # database and dir from migrate.toml
migrate --env prod up           # or MIGRATE_ENV=prod: [env.prod] over the top level
migrate sync --once             # [sync.default]; --job reports reads [sync.reports]
migrate status --config ci.toml # another file; or MIGRATE_CONFIG=ci.toml
```

A flag beats its environment variable (`DATABASE_URL`, `SYNC_SOURCE_URL`,
…), which beats `[env.NAME]`, which beats the top level of the file.
`${NAME}` is replaced with the environment variable `NAME`, so passwords stay
out of the file; an unset variable is an error, and so is a key migrate does
not know. Values are checked when the file is read, every problem listed at
once: URLs with a scheme migrate does not know, a `names` that is neither
`keep` nor `convention`, a `types` or `add` key that is not `table.column`,
an `add` without `type` or `expr`, an empty rule. `migrate sync check` goes
further and connects. `dir` is relative to the file.

### Checked before it runs

`up`, `rollback`, `redo`, `reset`, `refresh`, `fresh`, `--dry-run` and
`script` check the migrations they are about to run before running any of
them, and refuse when one has an error:

```text
migrate: migrations not run, fix these first:
  20261208120000_add_index.sql: up statement 1: error: CREATE INDEX CONCURRENTLY cannot run inside a transaction; mark the section "-- +migrate NoTransaction"
```

`migrate lint` runs the same checks on every file without a database, for
CI; it exits 1 on errors and also warns about files without a Down section:

```sh
migrate lint --dialect postgres   # or take the dialect from --database / migrate.toml
```

| Check | Engines |
|---|---|
| File names, duplicate versions, directives, a quote or comment left open | all |
| Parentheses that do not match | all |
| Client commands that are not SQL: `DELIMITER`, psql `\c`, sqlcmd `:setvar` | MySQL, PostgreSQL, SQL Server |
| `COMMIT`, `ROLLBACK`, `BEGIN`, `START TRANSACTION` in a section that runs in a transaction | all but SQL Server, where they nest |
| `CREATE INDEX CONCURRENTLY`, `VACUUM`, `CREATE DATABASE`, `ALTER SYSTEM` … outside a `NoTransaction` section | PostgreSQL, SQL Server, SQLite |
| `PRAGMA foreign_keys` inside a transaction, where it does nothing (warning) | SQLite |

It is not a SQL parser: a misspelled keyword or a missing table is still
found by the database, when the migration runs.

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
CREATE TABLE "posts" (
  "id" bigserial NOT NULL,
  "user_id" bigint NOT NULL,
  PRIMARY KEY ("id")
);
ALTER TABLE "users" ADD COLUMN "email" text NOT NULL;
ALTER TABLE "users" ADD CONSTRAINT "users_email_key" UNIQUE (email);
ALTER TABLE "posts" ADD CONSTRAINT "posts_user_id_fkey" FOREIGN KEY (user_id) REFERENCES users(id);

-- +migrate Down
ALTER TABLE "posts" DROP CONSTRAINT "posts_user_id_fkey";
ALTER TABLE "users" DROP CONSTRAINT "users_email_key";
DROP TABLE "posts";
ALTER TABLE "users" DROP COLUMN "email";
```

`--dev-url` (or `$DEV_DATABASE_URL`) is a database of the same engine and
version where `diff` replays your migrations in a scratch schema it creates
and drops; a throwaway container is ideal. SQLite needs none. Review the file
before you commit it: a diff knows structure, not intent — a renamed column
shows up as drop and add.

Tables, columns, collations, indexes, keys, checks, views, functions,
procedures and triggers are compared, and also enum and composite types and
standalone sequences on PostgreSQL and CockroachDB, domains and range types
on PostgreSQL, events on MySQL and MariaDB, and sequences and synonyms on
SQL Server. Views and triggers that use a table being changed are dropped
before the change and created again after it. On SQLite any table change
other than an index is a rebuild (create a copy from the desired `CREATE
TABLE`, copy the rows, swap), run with foreign keys off and outside a
transaction; TiDB cannot drop a clustered primary key, so a new primary key
there is a rebuild too. Adding an enum value on PostgreSQL also runs outside
a transaction, because the new value cannot be used before it is committed.

On SQL Server the `--dev-url` login must be allowed to create databases, and
the file has a `GO` after each statement. Constraints SQL Server named for
you (`PK__users__3213E83F…`) are named differently in every database, so the
file looks them up by what they cover instead of naming them.

Types and sequences are created before the tables that use them and dropped
after. A changed domain or type is created again under its name and the
columns that use it are converted through text; views and functions that use
it are dropped and created again around that. A changed sequence is altered
in place and keeps its current value, except on SQL Server when its type or
start changes, which drops and creates it. An event with no `STARTS` starts
when it is created, so its start time is not compared.

## Sync tables to another database

`migrate sync` copies tables between SQLite, PostgreSQL, MySQL, MariaDB and
SQL Server, in any direction — or into Elasticsearch, OpenSearch and MongoDB
(see below) — then keeps the target up to date: every row the
source inserts, updates or deletes is applied to the target, read from the
source's own change log. Missing tables are created on the target with the
closest types the target has; the same engine keeps its own types.

```sh
migrate sync --source mysql://app:secret@db:3306/app --target postgres://localhost:5432/copy
# users: copied 120000 rows
# orders: copied 845210 rows
# orders: applied 3 changed rows
# users: applied 1 changed rows
```

A PostgreSQL slot keeps WAL on the server until sync has applied it, so a
job you abandon should be dropped with its source, which removes the slot
and publication (and on SQL Server and SQLite the capture and triggers sync
added):

```sh
migrate sync drop --source postgres://… --target …
```

SQL Server keeps captured changes for three days by default; a job that
stops for longer has to be copied again, and sync says so.

It runs until interrupted. `--once` stops as soon as the target has caught
up, for runs from cron; `--copy-only` copies the tables and exits without
touching the change log, for sources that have none.

| Source | Change log | Needs |
|---|---|---|
| MySQL, MariaDB | binary log, read as a replica | `log_bin` on, `binlog_format=ROW`, `binlog_row_image=FULL` (MySQL 8's defaults; MariaDB needs `--log-bin --binlog-format=ROW`); a user with `REPLICATION SLAVE` and `REPLICATION CLIENT` |
| PostgreSQL | logical replication (`pgoutput`) | `wal_level=logical`; a user with `REPLICATION` that owns the tables. Sync creates a publication and a replication slot named `migrate_sync_…` |
| SQL Server | change data capture | SQL Server Agent running (not Express); sysadmin the first time, to enable capture on the database. Sync enables it for each synced table and creates a small `migrate_sync_marker` table, captured too, to tell when the capture job has caught up. Tables with `(max)`, `text`, `xml` or `image` columns need `sp_configure 'max text repl size', -1` first: otherwise SQL Server rejects writes of longer values once they are captured, and sync refuses to start |
| SQLite | triggers sync adds | write access to the file. Three triggers on each synced table record the keys of changed rows in a `migrate_sync_…` table in the same file; sync deletes what it has applied |

Rows are copied in primary-key order, a page (`--batch`, default 1000) at a
time, and each page is committed together with a checkpoint in the target's
`migrate_sync` table. The change log position is recorded before the copy
starts, so changes made while it runs are applied after it; each batch of
changes is committed together with the position it reached. Kill it, lose the
connection or press Ctrl-C, and the same command continues from the last
commit; a finished table is not copied again. `migrate sync drop` forgets the
checkpoint so the next run starts over (rows already copied stay and are
overwritten by key). `--tables a,b` picks tables, by name or pattern
(`--tables 'order_*'`), and `--exclude audit_log,tmp_*` leaves some out;
`--job NAME` keeps several syncs apart on one target.

Sync reads the source's current schema and writes to the target's. Pick
another one in the URL: `?search_path=sales` on PostgreSQL, the database in
the path on MySQL, and on SQL Server the login's default schema (`ALTER USER
… WITH DEFAULT_SCHEMA = sales`). `--schemas sales,hr` syncs several schemas
of a PostgreSQL, MySQL or SQL Server source in one job, into the schema or
database of the same name on a PostgreSQL, MySQL or SQL Server target
(created when missing), or into tables named `sales_orders` on SQLite,
Elasticsearch, OpenSearch and MongoDB. Output, `status` and `verify` name
tables `sales.orders`; `--tables`, `--exclude` and the rules below take
`sales.orders` for one schema's table, or `orders` for the table of that name
in every schema. A PostgreSQL source uses a single replication slot for all
of them. Jobs that an earlier version ran as `JOB/sales`, one per schema, are
not continued: `migrate sync drop --job default/sales` each of them, then
sync again.

`migrate sync status --target …` shows how far a job got:

```text
job default
  orders   copied, 845210 rows, 2026-12-10T09:12:44Z
  users    copied, 120000 rows, 2026-12-10T09:11:02Z
  changes  4 changed rows applied, at mysql-bin.000012:91822, 2026-12-10T09:30:15Z
```

`migrate sync check` runs every check a sync runs before it writes — the
tables, the rules, the target's names and types, the columns of target
tables that already exist, every source value a `--type` could change, and,
unless `--copy-only`, what following the change log needs: its settings, the
user's privileges (it connects as a replica on MySQL and PostgreSQL), and for
a job that ran, its slot, capture or triggers — and writes nothing. `migrate sync verify` compares
the source with the target row by row by primary key — or with each row's
document in Elasticsearch, OpenSearch and MongoDB — with the same rules, and
lists rows missing, different or extra on the target (exit status 1 when any
table differs):

```text
orders: 845210 rows match
users: 120000 rows; 1 missing, 2 different, 0 extra on the target
  missing row id=88
  row id=91 differs in email: source a@x.test, target b@x.test
```

Rows that change while it runs can show as different; run it when the source
is quiet. Columns from `--target-add` are not compared, and `--target-where`
and `--on-delete` leave differences on purpose.

A changed row is read again from the source by its primary key and written as
it is now, or deleted when the source no longer has it, so the target ends up
equal to the source whatever order changes arrive in; `TRUNCATE` empties the
target table too.

A column added at the end of a synced table on the source, while sync runs
or while it is stopped, is added to the target too, and the table is copied
again, so the rows that existed get the value the source gave them. On SQL
Server, where change data capture never captures a column added after it was
enabled, the table also gets a new capture instance in place of the one sync
created. Any other change (dropping or changing a column, a new primary key,
`DROP TABLE`, or dropping and creating it again while sync was not running)
stops the sync with an error that names the table; drop it on the target and
run `sync drop`, or sync it under another `--job`.

Every table needs a primary key, and the copy refuses to start — listing every
problem — when one has none or uses a type it cannot carry (PostgreSQL ranges,
geometry types). Only the primary key is created on the target, unless
`--indexes` also creates the other indexes and unique constraints on plain
columns (and on MongoDB collections), on the tables sync creates and on those
that exist but have no index on the same columns, after the rows are copied
so that the copy does not update them row by row; one with an expression, a
condition or included columns, one whose name a different index has, or one
the target refuses, is reported and skipped. Rows that trade unique values while sync follows them
are written without the target refusing them. Foreign keys, defaults and
checks are not copied. Where a target
cannot hold a value the copy stops with an error instead of changing it:

- NaN and infinity exist only in PostgreSQL (SQLite holds infinity).
- `decimal` is at most 65 digits in MySQL and 38 in SQL Server; an unbounded
  PostgreSQL `numeric` becomes `decimal(65,30)` and `decimal(38,10)`.
- MariaDB rejects JSON nested deeper than 31 levels.
- MySQL has no time zone in `datetime`, so `timestamptz` arrives in UTC;
  PostgreSQL and MySQL keep microseconds, SQL Server's 100 ns are rounded.
- PostgreSQL arrays arrive as JSON, enums and `interval`, `inet` and similar
  types as text, except on PostgreSQL itself.
- A text value longer than the target column, or with characters a SQL Server
  `varchar` code page cannot store, stops the copy — SQL Server would
  otherwise cut it short or turn the characters into `?` without an error.
  A text primary key gets the target's index limit (MySQL 3072 bytes, SQL
  Server 900), shared among the key's text columns.
- SQLite does not enforce declared lengths, so a SQLite `VARCHAR(20)` is
  copied as unbounded text.

Names keep their exact spelling and case by default. `--names convention`
writes them in the target's usual style instead — `UserAccounts.firstName`
becomes `user_accounts.first_name` on PostgreSQL, MySQL and SQLite, and
`user_accounts.first_name` becomes `UserAccounts.FirstName` on SQL Server.
Either way the copy refuses names that would turn into the same object on the
target: `Users` and `users` on SQL Server or SQLite, columns `id` and `ID`
anywhere but PostgreSQL, a name longer than PostgreSQL's 63 bytes.

`--rename` picks the names yourself, and wins over `--names`. It also keeps
apart names the convention cannot, such as `a_b` and `ab`, which become `AB`
and `Ab`, the same name on SQL Server's usual case-insensitive collation:

```sh
migrate sync … --rename users=customers --rename users.fname=first_name
```

Copy only part of a table, or more than it has, with rules the source runs:

```sh
migrate sync … --columns users=id,fname,email \
  --where "orders=status <> 'draft'" \
  --add "orders.region:varchar(10)='eu'" --add "order_items.amount:numeric(12,2)=price * quantity"
```

- `--columns T=a,b` copies only these columns; the primary key must be among
  them.
- `--where T=COND` copies only the rows matching `COND`. While following
  changes, a row that stops matching is deleted from the target, and one that
  starts matching is copied.
- `--add T.C:TYPE=EXPR` adds column `C`, computed by the source for every row
  it reads, so it follows changes to its inputs, even ones not copied.
  `TYPE` and `EXPR` are in the source's SQL; on the target the column gets
  the type sync would choose for a source column of that type.

The target can have rules of its own, in its SQL, on a SQL target:

```sh
migrate sync … --target-where "orders=locked = 0" \
  --target-add "orders.flag:int=CASE WHEN status = 'locked' THEN 1 ELSE 0 END" \
  --target-add "orders.synced_at:timestamp=CURRENT_TIMESTAMP" \
  --on-delete "orders=deleted_at = CURRENT_TIMESTAMP"
```

- `--target-where T=COND` overwrites or deletes a row of the target only when
  the target's row matches `COND`, so rows edited or locked on the target
  stay as they are. Rows the target does not have yet are always written.
- `--target-add T.C[:TYPE]=EXPR` sets column `C` to `EXPR` each time a row is
  written. `EXPR` sees the row as just written, so it can use the copied
  columns. `TYPE` is needed only when sync creates the table. With
  `--target-where`, it is set on every row the sync wrote, new or
  overwritten, even when the row no longer matches `COND` afterwards.
- `--on-delete T=keep` keeps the rows deleted on the source;
  `--on-delete "T=deleted_at = now()"` marks them instead. A `TRUNCATE` on
  the source does the same to every row. Only `keep` works on
  Elasticsearch, OpenSearch and MongoDB.

`COND` and `EXPR` run on the source as written. Before anything is copied,
each rule is checked and the source runs each table's query once, so a typo
stops the copy with every problem listed. In `migrate.toml` they are the
`[sync.JOB.rename]`, `.columns`, `.where`, `.add`, `.target_where`,
`.target_add` and `.on_delete` tables (see
[examples/migrate.toml](examples/migrate.toml)).

To get a different type than sync would choose, name it in the target's SQL:

```sh
migrate sync --source … --target … --type users.age=smallint --type orders.total=numeric(12,2)
```

A type that can never hold the column's values (binary to integer, a date to
a number) is refused at once. Anything that could change a value — a smaller
integer or decimal, a shorter string, text to number, date or JSON, a
timestamp to a date, a double to a real — has every source value checked
first; when one would not survive, nothing is copied and the error lists the
rows:

```text
migrate: cannot copy:
  users.age to smallint, row id=8812: 70000 does not fit in int16
```

### Into Elasticsearch, OpenSearch or MongoDB

The same command copies into a search index or a document database, and then
follows changes the same way. Nothing flows back from it to the source.

```sh
migrate sync --source postgres://… --target elasticsearch://elastic:secret@search:9200?tls=true
migrate sync --source mysql://…    --target opensearch://search:9200
migrate sync --source sqlite://app.db --target mongodb://app:secret@mongo:27017/app
```

Each table becomes an index (its name in lowercase) or a collection, and each
row a document whose id is the primary key: the key's value, or for a key of
several columns a JSON array of them on Elasticsearch and OpenSearch and a
subdocument on MongoDB. A missing index is created with a mapping chosen from
the column types; an index that exists is used as it is.

| Column | Elasticsearch, OpenSearch | MongoDB |
|---|---|---|
| integers | `short`, `integer`, `long` | int32, int64 |
| decimal | `scaled_float` up to 18 digits, else `keyword` (the exact digits stay in `_source`) | Decimal128 up to 34 digits, else string |
| float, double | `float`, `double` | double |
| text | `text` with a `keyword` subfield | string |
| binary | `binary` (base64) | binary |
| date, timestamp | `date`, with the exact text in `_source` | date; values finer than a millisecond stop the copy, use `--type t.c=string` |
| time, UUID | `keyword` | string |
| JSON | `object` not indexed (`enabled: false`) | subdocument or array |

`--type t.c=keyword` (any field type on Elasticsearch and OpenSearch) or
`--type t.c=string` (MongoDB) overrides the choice. Names with a dot, field
names Elasticsearch reserves (`_id`, `_source`…), MongoDB fields starting with
`$` and tables whose lowercase names collide are refused before anything is
written; `--names convention` gives snake_case, or camelCase on MongoDB.
NaN and infinity cannot be stored in Elasticsearch or OpenSearch. A SQL
`NULL` leaves the field out of the document, so it stays apart from a JSON
`null`, which is kept as `null`.

These stores have no transactions, so each page is written first and its
checkpoint, in a `migrate_sync` index or collection, after it: a run that dies
in between writes that page again, which changes nothing. `TRUNCATE` deletes
every document of the index or collection. `sync status` and `sync drop` work
on these targets too.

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

## Sponsor

Donations are voluntary and don't unlock anything. Besides Ko-fi, you can send [USDT or BTC](https://linzeyan.github.io/support/).

<a href="https://ko-fi.com/C7A32D2NFU"><img height="36" src="https://storage.ko-fi.com/cdn/kofi6.png?v=6" alt="Buy Me a Coffee at ko-fi.com"></a>
