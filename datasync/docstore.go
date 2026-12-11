package datasync

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// IsDocumentURL says whether u names a document store Options.TargetURL
// accepts:
//
//	elasticsearch://user:password@host:9200?tls=true
//	opensearch://user:password@host:9200?tls=true
//	mongodb://user:password@host:27017/database
//	mongodb+srv://user:password@cluster.example.com/database
//
// Each table becomes an Elasticsearch or OpenSearch index, or a MongoDB
// collection, with one document per row whose id is the row's primary key.
func IsDocumentURL(u string) bool {
	scheme, _, ok := strings.Cut(u, "://")
	return ok && slices.Contains([]string{"elasticsearch", "opensearch", "mongodb", "mongodb+srv"}, scheme)
}

func openDocStore(ctx context.Context, opts Options) (store, error) {
	u, err := url.Parse(opts.TargetURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", redactURLError(err))
	}
	switch u.Scheme {
	case "elasticsearch", "opensearch":
		return openSearchStore(ctx, u, opts)
	case "mongodb", "mongodb+srv":
		return openMongoStore(ctx, opts)
	}
	return nil, fmt.Errorf("unknown document store %q", u.Scheme)
}

// redactURLError drops the URL, which can hold a password, from err.
func redactURLError(err error) error {
	if ue, ok := err.(*url.Error); ok {
		return ue.Err
	}
	return err
}

// checkpointID names a job's checkpoint for a table in a document store.
func checkpointID(job, tbl string) string {
	b, _ := json.Marshal([]string{job, tbl})
	return string(b)
}

// docTypes reads Options.Types for a document store: allowed says which
// target types a column may be given.
func docTypes(tables []*table, types map[string]string, allowed func(string) error) (map[*column]string, []string) {
	out := map[*column]string{}
	var problems []string
	for spec, typ := range types {
		tn, cn, _ := strings.Cut(spec, ".")
		var col *column
		for _, t := range tables {
			if t.name == tn {
				col = t.col(cn)
			}
		}
		switch {
		case col == nil:
			problems = append(problems, fmt.Sprintf("--type %s: no such table.column among the tables being copied", spec))
		case allowed(typ) != nil:
			problems = append(problems, fmt.Sprintf("%s: %v", spec, allowed(typ)))
		default:
			out[col] = typ
		}
	}
	slices.Sort(problems)
	return out, problems
}

// docNameProblems lists table and column names a document store cannot
// take: table and field say what is wrong with one name, "" when nothing.
func docNameProblems(tables []*table, foldTable func(string) string, table, field func(string) string) []string {
	var problems []string
	seen := map[string]string{}
	for _, t := range tables {
		if why := table(t.out()); why != "" {
			problems = append(problems, fmt.Sprintf("%s: %s", t.id(), why))
		}
		k := foldTable(t.out())
		if prev, ok := seen[k]; ok {
			problems = append(problems, fmt.Sprintf("tables %s and %s would both be %q on the target", prev, t.id(), k))
		}
		seen[k] = t.id()
		cols := map[string]string{}
		for _, c := range t.cols {
			if why := field(c.out()); why != "" {
				problems = append(problems, fmt.Sprintf("%s.%s: %s", t.id(), c.name, why))
			}
			if prev, ok := cols[c.out()]; ok {
				problems = append(problems, fmt.Sprintf("%s: columns %s and %s would both be field %q", t.id(), prev, c.name, c.out()))
			}
			cols[c.out()] = c.name
		}
	}
	return problems
}

// textOf is the text a canonical value of kind k is written as where a
// document store keeps it as a string.
func textOf(k kind, v any) string {
	switch x := v.(type) {
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case time.Time:
		switch k {
		case kindDate:
			return x.Format("2006-01-02")
		case kindTimestamp:
			return x.Format("2006-01-02T15:04:05.999999999")
		}
		return x.Format("2006-01-02T15:04:05.999999999Z")
	case string:
		return x
	}
	return fmt.Sprint(v)
}

// keyIndexes are the positions of t's key columns among its columns.
func keyIndexes(t *table) []int {
	idx := make([]int, len(t.key))
	for i, k := range t.key {
		idx[i] = slices.Index(t.cols, k)
	}
	return idx
}

// rowKey is the canonical key of the row starting at page[at].
func rowKey(idx []int, page []any, at int) []any {
	key := make([]any, len(idx))
	for i, c := range idx {
		key[i] = page[at+c]
	}
	return key
}

// docRuleProblems lists the rules of tables a document store cannot run:
// they are written in SQL.
func docRuleProblems(tables []*table) []string {
	var problems []string
	for _, t := range tables {
		if t.targetWhere != "" || len(t.targetAdd) > 0 {
			problems = append(problems, t.id()+": --target-where and --target-add need a SQL target")
		}
		if t.onDelete != "" && t.onDelete != "keep" {
			problems = append(problems, t.id()+": --on-delete can only be keep on a document store")
		}
	}
	return problems
}
