package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/linzeyan/migrate/dburl"
)

func TestSyncIntoMongoDB(t *testing.T) {
	base := os.Getenv("MIGRATE_TEST_MONGODB_URL")
	if base == "" {
		if os.Getenv("MIGRATE_TEST_REQUIRE_ALL") != "" {
			t.Fatal("MIGRATE_TEST_MONGODB_URL is not set")
		}
		t.Skip("MIGRATE_TEST_MONGODB_URL is not set")
	}
	dstURL := fmt.Sprintf("%s/cli_%d", base, time.Now().UnixNano())
	client, err := mongo.Connect(options.Client().ApplyURI(dstURL))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database(dstURL[strings.LastIndex(dstURL, "/")+1:])
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	srcURL := "sqlite://" + filepath.Join(t.TempDir(), "src.db")
	src, _, err := dburl.Open(srcURL)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, q := range []string{`CREATE TABLE user_accounts (id INTEGER PRIMARY KEY, full_name TEXT)`, `INSERT INTO user_accounts VALUES (1, 'ada'), (2, 'alan')`} {
		if _, err := src.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if code, out, errOut := runCLI(t, "sync", "--once", "--names", "convention", "--source", srcURL, "--target", dstURL); code != 0 || out != "user_accounts: copied 2 rows\n" {
		t.Fatalf("%d %q %q", code, out, errOut)
	}
	if _, err := src.Exec(`UPDATE user_accounts SET full_name = 'Ada' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if code, out, errOut := runCLI(t, "sync", "--once", "--names", "convention", "--source", srcURL, "--target", dstURL); code != 0 || !strings.Contains(out, "applied 1 changed rows") {
		t.Fatalf("%d %q %q", code, out, errOut)
	}
	var doc bson.M
	if err := db.Collection("userAccounts").FindOne(context.Background(), bson.D{{Key: "_id", Value: int64(1)}}).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	if doc["fullName"] != "Ada" {
		t.Fatalf("--names convention gives MongoDB camelCase names, and the change is applied: %v", doc)
	}
	if code, out, _ := runCLI(t, "sync", "status", "--target", dstURL); code != 0 || !strings.Contains(out, "user_accounts") || !strings.Contains(out, "changes") {
		t.Fatalf("%d %q", code, out)
	}
	if code, out, _ := runCLI(t, "sync", "drop", "--source", srcURL, "--target", dstURL); code != 0 || !strings.Contains(out, "forgot job default") {
		t.Fatalf("%d %q", code, out)
	}
}
