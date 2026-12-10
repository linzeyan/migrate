package datasync

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/linzeyan/migrate/internal/testdb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func createPeople(t *testing.T, tg testdb.Target) {
	t.Helper()
	exec(t, tg, `CREATE TABLE people (id int NOT NULL PRIMARY KEY, email varchar(100), team int, nick varchar(50))`,
		`CREATE UNIQUE INDEX people_email ON people (email)`,
		`CREATE INDEX people_team_nick ON people (team, nick)`,
		`INSERT INTO people VALUES (1, 'a@x', 1, 'a'), (2, 'b@x', 1, 'b'), (3, NULL, 2, 'c'), (4, 'd@x', 2, 'd')`)
	switch fam(tg) {
	case "postgres", "sqlite":
		exec(t, tg, `CREATE INDEX people_lower_nick ON people (lower(nick))`)
	}
}

func indexesOf(t *testing.T, tg testdb.Target, name string) []string {
	t.Helper()
	ctx := context.Background()
	e, err := open(ctx, tg.DB, tg.Dialect)
	if err != nil {
		t.Fatal(err)
	}
	defer e.conn.Close()
	tbl := &table{name: name}
	if err := inspectIndexes(ctx, e.conn, e.family, []*table{tbl}); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, ix := range tbl.indexes {
		out = append(out, fmt.Sprintf("%s unique=%v %s", ix.name, ix.unique, strings.Join(ix.cols, ",")))
	}
	slices.Sort(out)
	return out
}

// Indexes reach the target with the table, and while following changes
// rows may trade unique values, within one transaction of the source or
// across batches, without the target refusing the write.
func TestSyncCopiesIndexesAndKeepsUniqueValuesMoving(t *testing.T) {
	eachFollower(t, func(t *testing.T, src, dst testdb.Target) {
		createPeople(t, src)
		opts := syncOpts(src, dst, 1)
		opts.Indexes = true
		var notes []string
		opts.Progress = func(p Progress) {
			if p.Note != "" {
				notes = append(notes, p.Note)
			}
		}
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		want := []string{"people_email unique=true email", "people_team_nick unique=false team,nick"}
		if got := indexesOf(t, dst, "people"); !slices.Equal(got, want) {
			t.Fatalf("target indexes %v, want %v", got, want)
		}
		if fam(src) == "postgres" || fam(src) == "sqlite" {
			if len(notes) != 1 || !strings.Contains(notes[0], "people_lower_nick is not copied") {
				t.Fatalf("notes %q, want one about the expression index", notes)
			}
		}
		tx, err := src.DB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{`UPDATE people SET email = 'tmp' WHERE id = 1`, `UPDATE people SET email = 'a@x' WHERE id = 2`, `UPDATE people SET email = 'b@x' WHERE id = 1`} {
			if _, err := tx.Exec(q); err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		exec(t, src, `UPDATE people SET nick = 'later' WHERE id = 4`, `UPDATE people SET email = 'z@x' WHERE id = 2`, `UPDATE people SET email = 'a@x' WHERE id = 4`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if m := mismatch(t, src, dst, "people"); m != "" {
			t.Fatal(m)
		}
	})
}

func TestIndexesIntoMongoDB(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		if dst.name != "mongodb" {
			return
		}
		src := openSource(t, "sqlite")
		createPeople(t, src)
		opts := docOpts(src, dst, 1)
		opts.Indexes = true
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		exec(t, src, `UPDATE people SET nick = 'later' WHERE id = 4`, `UPDATE people SET email = 'z@x' WHERE id = 2`, `UPDATE people SET email = 'b@x' WHERE id = 4`,
			`INSERT INTO people VALUES (5, NULL, 3, 'e')`)
		if err := Sync(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if m := docMismatch(t, src, dst, "people", opts); m != "" {
			t.Fatal(m)
		}
		u, err := url.Parse(dst.url)
		if err != nil {
			t.Fatal(err)
		}
		client, err := mongo.Connect(options.Client().ApplyURI(dst.url))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = client.Disconnect(context.Background()) }()
		cur, err := client.Database(strings.TrimPrefix(u.Path, "/")).Collection("people").Indexes().List(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var specs []bson.M
		if err := cur.All(context.Background(), &specs); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range specs {
			got = append(got, fmt.Sprintf("%v unique=%v", s["name"], s["unique"] == true))
		}
		slices.Sort(got)
		if want := []string{"_id_ unique=false", "people_email unique=true", "people_team_nick unique=false"}; !slices.Equal(got, want) {
			t.Fatalf("MongoDB indexes %v, want %v", got, want)
		}
	})
}

func TestIndexesReachTargetTablesThatExist(t *testing.T) {
	for _, d := range engines {
		t.Run("sqlite_to_"+d, func(t *testing.T) {
			src, dst := testdb.Open(t, "sqlite"), testdb.Open(t, d)
			createPeople(t, src)
			exec(t, dst, `CREATE TABLE people (id int NOT NULL PRIMARY KEY, email varchar(100), team int, nick varchar(50))`,
				`CREATE UNIQUE INDEX people_email ON people (email)`, `CREATE INDEX people_team_nick ON people (nick)`)
			opts := Options{Source: src.DB, SourceDialect: src.Dialect, Target: dst.DB, TargetDialect: dst.Dialect, Indexes: true}
			var notes []string
			opts.Progress = func(p Progress) {
				if p.Note != "" {
					notes = append(notes, p.Note)
				}
			}
			if err := Copy(context.Background(), opts); err != nil {
				t.Fatal(err)
			}
			want := []string{"people_email unique=true email", "people_team_nick unique=false nick"}
			if got := indexesOf(t, dst, "people"); !slices.Equal(got, want) {
				t.Fatalf("target indexes %v, want %v", got, want)
			}
			if !strings.Contains(strings.Join(notes, "\n"), "people_team_nick is not copied: the target table has an index of that name") {
				t.Fatalf("notes %q", notes)
			}
			drop := `DROP INDEX people_team_nick`
			switch fam(dst) {
			case "mysql", "sqlserver":
				drop += ` ON people`
			}
			exec(t, dst, drop)
			if err := Copy(context.Background(), opts); err != nil {
				t.Fatal(err)
			}
			want[1] = "people_team_nick unique=false team,nick"
			if got := indexesOf(t, dst, "people"); !slices.Equal(got, want) {
				t.Fatalf("after the next run, target indexes %v, want %v", got, want)
			}
		})
	}
}
