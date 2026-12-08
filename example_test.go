package migrate_test

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"testing/fstest"

	"github.com/linzeyan/migrate"
	_ "modernc.org/sqlite"
)

func ExampleMigrator_Up() {
	dir, _ := os.MkdirTemp("", "migrate-example")
	defer func() { _ = os.RemoveAll(dir) }()
	db, err := sql.Open("sqlite", filepath.Join(dir, "app.db"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	files := fstest.MapFS{
		"20261208120000_create_users.sql": {Data: []byte(`-- +migrate Up
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);

-- +migrate Down
DROP TABLE users;
`)},
	}
	m, err := migrate.New(db, migrate.SQLite, files, migrate.Config{})
	if err != nil {
		log.Fatal(err)
	}
	res, err := m.Up(context.Background(), 0)
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range res {
		fmt.Println(r.Direction, r.Version, r.Name)
	}

	status, _ := m.Status(context.Background())
	fmt.Println(status[0].State, "in batch", status[0].Batch)
	// Output:
	// up 20261208120000 create_users
	// applied in batch 1
}

func ExampleGoMigration() {
	dir, _ := os.MkdirTemp("", "migrate-example")
	defer func() { _ = os.RemoveAll(dir) }()
	db, err := sql.Open("sqlite", filepath.Join(dir, "app.db"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	files := fstest.MapFS{
		"20261208120000_create_posts.sql": {Data: []byte(`-- +migrate Up
CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT NOT NULL, slug TEXT);
INSERT INTO posts (title) VALUES ('Hello');
-- +migrate Down
DROP TABLE posts;
`)},
	}
	backfillSlugs := migrate.GoMigration{
		Version: 20261208130000,
		Name:    "backfill_slugs",
		Up: func(ctx context.Context, db migrate.Execer) error {
			_, err := db.ExecContext(ctx, `UPDATE posts SET slug = lower(title) WHERE slug IS NULL`)
			return err
		},
	}
	m, err := migrate.New(db, migrate.SQLite, files, migrate.Config{Go: []migrate.GoMigration{backfillSlugs}})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := m.Up(context.Background(), 0); err != nil {
		log.Fatal(err)
	}
	var slug string
	_ = db.QueryRow(`SELECT slug FROM posts`).Scan(&slug)
	fmt.Println(slug)
	// Output: hello
}
