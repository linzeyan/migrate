package datasync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/linzeyan/migrate/internal/testdb"
)

// docTarget is a throwaway document store for one test.
type docTarget struct {
	name string
	url  string
	// read returns every document of a table's index or collection by id,
	// each field decoded back into the canonical value of the source
	// column's kind.
	read func(t *testing.T, tbl *table) map[string]map[string]any
}

var docEngines = []struct{ name, env string }{
	{"elasticsearch", "MIGRATE_TEST_ELASTICSEARCH_URL"},
	{"opensearch", "MIGRATE_TEST_OPENSEARCH_URL"},
	{"mongodb", "MIGRATE_TEST_MONGODB_URL"},
}

// eachDocTarget runs fn for every document store whose URL is set.
func eachDocTarget(t *testing.T, fn func(t *testing.T, dst docTarget)) {
	t.Helper()
	for _, e := range docEngines {
		t.Run(e.name, func(t *testing.T) { fn(t, openDocTarget(t, e.name, e.env)) })
	}
}

// eachSourceIntoDocs runs fn for every source engine into every document
// store, each run with a store of its own.
func eachSourceIntoDocs(t *testing.T, sources []string, fn func(t *testing.T, src string, dst docTarget)) {
	t.Helper()
	for _, e := range docEngines {
		t.Run(e.name, func(t *testing.T) {
			for _, s := range sources {
				t.Run(s, func(t *testing.T) { fn(t, s, openDocTarget(t, e.name, e.env)) })
			}
		})
	}
}

func openDocTarget(t *testing.T, name, env string) docTarget {
	t.Helper()
	base := os.Getenv(env)
	if base == "" {
		if os.Getenv("MIGRATE_TEST_REQUIRE_ALL") != "" {
			t.Fatalf("%s is not set", env)
		}
		t.Skipf("%s is not set", env)
	}
	if name == "mongodb" {
		return openMongoTarget(t, base)
	}
	return openSearchTarget(t, name, base)
}

func searchHTTP(t *testing.T, base, method, path string, body string) []byte {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, "http://"+u.Host+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode >= 300 {
		t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, out)
	}
	return out
}

// openSearchTarget empties the cluster before and after the test, so
// tests that copy tables of the same name do not see each other's.
func openSearchTarget(t *testing.T, name, base string) docTarget {
	t.Helper()
	wipe := func() {
		var indexes []struct{ Index string }
		if err := json.Unmarshal(searchHTTP(t, base, "GET", "/_cat/indices?format=json", ""), &indexes); err != nil {
			t.Fatal(err)
		}
		for _, ix := range indexes {
			if !strings.HasPrefix(ix.Index, ".") {
				searchHTTP(t, base, "DELETE", "/"+url.PathEscape(ix.Index), "")
			}
		}
	}
	wipe()
	t.Cleanup(wipe)
	return docTarget{name: name, url: base, read: func(t *testing.T, tbl *table) map[string]map[string]any {
		t.Helper()
		index := strings.ToLower(tbl.out())
		searchHTTP(t, base, "POST", "/"+index+"/_refresh", "")
		d := json.NewDecoder(bytes.NewReader(searchHTTP(t, base, "POST", "/"+index+"/_search", `{"size":10000}`)))
		d.UseNumber()
		var r struct {
			Hits struct {
				Hits []struct {
					ID     string         `json:"_id"`
					Source map[string]any `json:"_source"`
				} `json:"hits"`
			}
		}
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		out := map[string]map[string]any{}
		for _, h := range r.Hits.Hits {
			doc := map[string]any{}
			for _, c := range tbl.cols {
				if v, ok := h.Source[c.out()]; ok {
					doc[c.name] = fromSearch(t, c.kind, v)
				}
			}
			out[h.ID] = doc
		}
		return out
	}}
}

// fromSearch turns a field of _source back into a canonical value.
func fromSearch(t *testing.T, k kind, v any) any {
	t.Helper()
	if v == nil {
		return nil
	}
	fail := func(err error) any {
		t.Helper()
		t.Fatalf("%s field %#v: %v", k, v, err)
		return nil
	}
	switch k {
	case kindInt16, kindInt32, kindInt64:
		n, err := v.(json.Number).Int64()
		if err != nil {
			return fail(err)
		}
		return n
	case kindFloat32, kindFloat64:
		f, err := v.(json.Number).Float64()
		if err != nil {
			return fail(err)
		}
		return f
	case kindDecimal:
		return fmt.Sprint(v)
	case kindBytes:
		b, err := base64.StdEncoding.DecodeString(v.(string))
		if err != nil {
			return fail(err)
		}
		return b
	case kindDate, kindTimestamp, kindTimestampTZ:
		tm, err := toTime(v.(string), k == kindTimestampTZ)
		if err != nil {
			return fail(err)
		}
		return tm
	case kindJSON:
		b, err := json.Marshal(v)
		if err != nil {
			return fail(err)
		}
		return string(b)
	}
	return v
}

// openMongoTarget gives the test a database of its own.
func openMongoTarget(t *testing.T, base string) docTarget {
	t.Helper()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	u.Path = "/mt_" + hex.EncodeToString(b)
	client, err := mongo.Connect(options.Client().ApplyURI(u.String()))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database(strings.TrimPrefix(u.Path, "/"))
	t.Cleanup(func() {
		_ = db.Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	return docTarget{name: "mongodb", url: u.String(), read: func(t *testing.T, tbl *table) map[string]map[string]any {
		t.Helper()
		cur, err := db.Collection(tbl.out()).Find(context.Background(), bson.D{})
		if err != nil {
			t.Fatal(err)
		}
		var docs []bson.D
		if err := cur.All(context.Background(), &docs); err != nil {
			t.Fatal(err)
		}
		out := map[string]map[string]any{}
		for _, d := range docs {
			fields := map[string]any{}
			for _, e := range d {
				fields[e.Key] = e.Value
			}
			doc := map[string]any{}
			for _, c := range tbl.cols {
				if v, ok := fields[c.out()]; ok {
					doc[c.name] = fromMongo(t, c.kind, v)
				}
			}
			out[fmt.Sprint(fields["_id"])] = doc
		}
		return out
	}}
}

// fromMongo turns a field of a MongoDB document back into a canonical
// value.
func fromMongo(t *testing.T, k kind, v any) any {
	t.Helper()
	switch x := v.(type) {
	case nil:
		return nil
	case int32:
		return int64(x)
	case bson.Decimal128:
		return x.String()
	case bson.Binary:
		return x.Data
	case bson.DateTime:
		return x.Time().UTC()
	case string:
		if k == kindJSON {
			b, _ := json.Marshal(x)
			return string(b)
		}
		if k == kindDate || k == kindTimestamp || k == kindTimestampTZ {
			tm, err := toTime(x, k == kindTimestampTZ)
			if err != nil {
				t.Fatal(err)
			}
			return tm
		}
	case bson.D, bson.A, int64, float64, bool:
		if k == kindJSON {
			b, err := json.Marshal(plainJSON(x))
			if err != nil {
				t.Fatal(err)
			}
			return string(b)
		}
	}
	return v
}

func plainJSON(v any) any {
	switch x := v.(type) {
	case bson.D:
		m := map[string]any{}
		for _, e := range x {
			m[e.Key] = plainJSON(e.Value)
		}
		return m
	case bson.A:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = plainJSON(e)
		}
		return out
	case bson.Decimal128:
		return json.Number(x.String())
	case int32, int64:
		return json.Number(fmt.Sprint(x))
	case float64:
		return json.Number(fmt.Sprint(x))
	}
	return v
}

// docMismatch compares a source table with its documents, matched by the
// key fields each document holds, and describes the first difference.
func docMismatch(t *testing.T, src testdb.Target, dst docTarget, name string, opts Options) string {
	t.Helper()
	tbl, want := readTable(t, src, name)
	rename(opts.Names, opts.Rename, dst.name, []*table{tbl})
	docs := dst.read(t, tbl)
	if len(docs) != len(want) {
		return fmt.Sprintf("%s: %d documents, %d source rows", name, len(docs), len(want))
	}
	id := func(r map[string]any) string {
		key := make([]any, len(tbl.key))
		for i, k := range tbl.key {
			key[i] = r[k.name]
		}
		return keyID(key)
	}
	byKey := map[string]map[string]any{}
	for _, d := range docs {
		byKey[id(d)] = d
	}
	for _, w := range want {
		g, ok := byKey[id(w)]
		if !ok {
			return fmt.Sprintf("%s: no document for row %s", name, id(w))
		}
		for _, c := range tbl.cols {
			v, present := g[c.name]
			switch {
			case w[c.name] == nil && present:
				return fmt.Sprintf("%s row %s, %s: SQL NULL must leave the field out, document has %s", name, id(w), c.name, show(v))
			case w[c.name] == nil:
				continue
			case !present:
				return fmt.Sprintf("%s row %s: document has no field %s", name, id(w), c.name)
			case c.kind == kindJSON && w[c.name] == "null" && v == nil:
				continue
			}
			if !sameValue(c.kind, w[c.name], g[c.name], 0) {
				return fmt.Sprintf("%s row %s, %s: document has %s, source %s", name, id(w), c.name, show(g[c.name]), show(w[c.name]))
			}
		}
	}
	return ""
}

func docOpts(src testdb.Target, dst docTarget, batch int) Options {
	return Options{Source: src.DB, SourceDialect: src.Dialect, SourceURL: src.URL, TargetURL: dst.url, Batch: batch, Once: true}
}

// finerThanMillis are the typeRows columns with values MongoDB dates
// cannot hold.
var finerThanMillis = map[string]string{"types.ts": "string", "types.tstz": "string"}

func TestCopyEveryTypeToDocumentStores(t *testing.T) {
	eachSourceIntoDocs(t, engines, func(t *testing.T, s string, dst docTarget) {
		src := testdb.Open(t, s)
		createTypes(t, src)
		opts := docOpts(src, dst, 3)
		if dst.name == "mongodb" {
			err := Copy(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), "finer than the milliseconds") || !strings.Contains(err.Error(), "--type types.ts=string") {
				t.Fatalf("a timestamp MongoDB cannot hold must stop the copy and name the fix: %v", err)
			}
			opts.Types = finerThanMillis
			opts.Job = "with-types"
		}
		if err := Copy(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if m := docMismatch(t, src, dst, "types", opts); m != "" {
			t.Fatal(m)
		}
		checks, err := Verify(context.Background(), opts)
		if err != nil || len(checks) != 1 || !checks[0].OK() {
			t.Fatalf("verify right after the copy: %+v %v", checks, err)
		}
	})
}

func TestDocumentIDsAndMappings(t *testing.T) {
	ctx := context.Background()
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "sqlite")
		createFollowTables(t, src, 3)
		if err := Copy(ctx, docOpts(src, dst, 10)); err != nil {
			t.Fatal(err)
		}
		pairs := dst.read(t, &table{name: "pairs", cols: []*column{{name: "a", kind: kindString}, {name: "b", kind: kindInt32}, {name: "v", kind: kindString}}})
		want := `["x","1"]`
		if dst.name == "mongodb" {
			want = `{"a":"x","b":{"$numberInt":"1"}}`
		}
		if pairs[want] == nil {
			t.Fatalf("a composite key becomes the id %s; ids: %v", want, keys(pairs))
		}
		items := dst.read(t, &table{name: "items", cols: []*column{{name: "id", kind: kindInt32}}})
		if items["1"] == nil {
			t.Fatalf("a single-column key becomes the id 1; ids: %v", keys(items))
		}
		if dst.name != "mongodb" {
			var m map[string]struct {
				Mappings struct {
					Properties map[string]struct {
						Type          string
						ScalingFactor float64 `json:"scaling_factor"`
						Fields        map[string]struct{ Type string }
					}
				}
			}
			if err := json.Unmarshal(searchHTTP(t, dst.url, "GET", "/items/_mapping", ""), &m); err != nil {
				t.Fatal(err)
			}
			p := m["items"].Mappings.Properties
			if p["id"].Type != "integer" || p["price"].Type != "scaled_float" || p["price"].ScalingFactor != 100 ||
				p["name"].Type != "text" || p["name"].Fields["keyword"].Type != "keyword" {
				t.Fatalf("mapping: %+v", p)
			}
		}
	})
}

func keys(m map[string]map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func docStatus(t *testing.T, dst docTarget) (JobStatus, error) {
	t.Helper()
	return Status(context.Background(), Options{TargetURL: dst.url})
}

func TestDocumentStoresRefuseNamesTheyCannotTake(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "postgres")
		exec(t, src, `CREATE TABLE "a.b" ("x.y" int PRIMARY KEY, "_id" int, "$z" int)`, `CREATE TABLE "Dup" (id int PRIMARY KEY)`, `CREATE TABLE "dup" (id int PRIMARY KEY)`)
		err := Copy(context.Background(), docOpts(src, dst, 10))
		if err == nil {
			t.Fatal("names the store cannot take must stop the copy")
		}
		for _, want := range []string{"a.b.x.y", "_id"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the error must name %s: %v", want, err)
			}
		}
		if dst.name != "mongodb" && !strings.Contains(err.Error(), `would both be "dup"`) {
			t.Errorf("index names are lowercase, so Dup and dup collide: %v", err)
		}
		if dst.name == "mongodb" && !strings.Contains(err.Error(), "$z") {
			t.Errorf("a field starting with $ must be refused: %v", err)
		}
	})
}

func TestSyncFollowsChangesIntoDocumentStores(t *testing.T) {
	ctx := context.Background()
	eachSourceIntoDocs(t, followers, func(t *testing.T, s string, dst docTarget) {
		src := openSource(t, s)
		createFollowTables(t, src, 30)
		opts := docOpts(src, dst, 7)
		if err := Sync(ctx, opts); err != nil {
			t.Fatal(err)
		}
		requireSameDocs(t, src, dst, opts)
		for round := 1; round <= 2; round++ {
			changeRows(t, src, round)
			if err := Sync(ctx, opts); err != nil {
				t.Fatal(err)
			}
			requireSameDocs(t, src, dst, opts)
		}
		empty := `DELETE FROM pairs`
		if s == "postgres" || s == "mysql" || s == "mariadb" {
			empty = `TRUNCATE TABLE pairs`
		}
		exec(t, src, empty, `INSERT INTO pairs (a, b, v) VALUES ('after', 1, 'emptied')`)
		var emptied bool
		opts.Progress = func(p Progress) { emptied = emptied || p.Emptied }
		if err := Sync(ctx, opts); err != nil {
			t.Fatal(err)
		}
		requireSameDocs(t, src, dst, opts)
		if s != "sqlite" && s != "sqlserver" && !emptied {
			t.Error("TRUNCATE must empty the index or collection")
		}
		st, err := docStatus(t, dst)
		if err != nil || !st.Following || len(st.Tables) != 2 || st.Tables[0].Table != "items" || !st.Tables[0].Done || st.Changes == 0 {
			t.Fatalf("status: %+v, %v", st, err)
		}
		if err := Drop(ctx, Options{TargetURL: dst.url, Source: src.DB, SourceDialect: src.Dialect}); err != nil {
			t.Fatal(err)
		}
		if st, err := docStatus(t, dst); err != nil || st.Following || len(st.Tables) > 0 {
			t.Fatalf("after drop: %+v, %v", st, err)
		}
		if left := leftovers(t, src); len(left) > 0 {
			t.Fatalf("drop left on the source: %v", left)
		}
	})
}

func requireSameDocs(t *testing.T, src testdb.Target, dst docTarget, opts Options) {
	t.Helper()
	for _, n := range []string{"items", "pairs"} {
		if m := docMismatch(t, src, dst, n, opts); m != "" {
			t.Fatal(m)
		}
	}
}

func TestCopyToDocumentStoresResumes(t *testing.T) {
	eachDocTarget(t, func(t *testing.T, dst docTarget) {
		src := testdb.Open(t, "sqlite")
		createFollowTables(t, src, 40)
		ctx, cancel := context.WithCancel(context.Background())
		opts := docOpts(src, dst, 5)
		pages := 0
		opts.Progress = func(p Progress) {
			if pages++; pages == 3 {
				cancel()
			}
		}
		if err := Copy(ctx, opts); !errors.Is(err, context.Canceled) {
			t.Fatalf("want the copy cancelled after 3 pages, got %v", err)
		}
		st, err := docStatus(t, dst)
		if err != nil || len(st.Tables) != 1 || st.Tables[0].Rows != 15 || st.Tables[0].Done {
			t.Fatalf("the checkpoint must hold the 3 pages written: %+v, %v", st, err)
		}
		var resumed []Progress
		opts.Progress = func(p Progress) { resumed = append(resumed, p) }
		if err := Copy(context.Background(), opts); err != nil {
			t.Fatal(err)
		}
		if resumed[0].Rows != 20 {
			t.Fatalf("the rerun must start after the 15 rows already copied: %+v", resumed[0])
		}
		for _, n := range []string{"items", "pairs"} {
			if m := docMismatch(t, src, dst, n, opts); m != "" {
				t.Fatal(m)
			}
		}
		if st, err := docStatus(t, dst); err != nil || st.Tables[0].Rows != 40 || !st.Tables[0].Done {
			t.Fatalf("status: %+v, %v", st, err)
		}
	})
}

func TestDocumentURLs(t *testing.T) {
	for u, want := range map[string]bool{
		"elasticsearch://h:9200": true, "opensearch://u:p@h?tls=true": true, "mongodb://h/db": true,
		"mongodb+srv://c.example.com/db": true, "postgres://h/db": false, "sqlite:///tmp/x": false, "elasticsearch:h": false,
	} {
		if IsDocumentURL(u) != want {
			t.Errorf("IsDocumentURL(%q) = %v", u, !want)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := openStore(ctx, Options{TargetURL: "mongodb://127.0.0.1:1"}); err == nil || !strings.Contains(err.Error(), "names no database") {
		t.Errorf("a MongoDB URL without a database: %v", err)
	}
	_, err := openStore(ctx, Options{TargetURL: "elasticsearch://user:secret@127.0.0.1:1"})
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("an unreachable cluster must fail without showing the password: %v", err)
	}
}
