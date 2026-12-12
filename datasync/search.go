package datasync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// searchStore writes to Elasticsearch or OpenSearch over their REST API:
// one index per table, documents written with _bulk.
type searchStore struct {
	engine     string
	base       string
	user, pass string
	job        string
	batch      int
	http       *http.Client
	types      map[*column]string
	keys       map[*table][]int
	check      bool
}

// bulkBytes is how large one _bulk request grows before it is sent.
const bulkBytes = 8 << 20

func openSearchStore(ctx context.Context, u *url.URL, opts Options) (*searchStore, error) {
	scheme := "http"
	q := u.Query()
	if q.Get("tls") == "true" {
		scheme = "https"
	}
	host := u.Host
	if u.Port() == "" {
		host += ":9200"
	}
	s := &searchStore{
		engine: u.Scheme, base: scheme + "://" + host + strings.TrimSuffix(u.Path, "/"),
		job: opts.Job, batch: opts.Batch, http: &http.Client{}, keys: map[*table][]int{},
	}
	if u.User != nil {
		s.user = u.User.Username()
		s.pass, _ = u.User.Password()
	}
	if _, _, err := s.do(ctx, http.MethodGet, "/", nil); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *searchStore) family() string { return s.engine }
func (s *searchStore) close() error   { s.http.CloseIdleConnections(); return nil }

// do sends a request and returns the status and body of a response under
// 300, or 404; anything else is an error.
func (s *searchStore) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		if strings.HasPrefix(path, "/_bulk") {
			req.Header.Set("Content-Type", "application/x-ndjson")
		}
	}
	if s.user != "" {
		req.SetBasicAuth(s.user, s.pass)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, nil, redactURLError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNotFound {
		return resp.StatusCode, out, &searchError{status: resp.StatusCode, body: out, what: method + " " + strings.SplitN(path, "?", 2)[0]}
	}
	return resp.StatusCode, out, nil
}

type searchError struct {
	status int
	body   []byte
	what   string
}

func (e *searchError) Error() string {
	var r struct {
		Error struct{ Type, Reason string }
	}
	if json.Unmarshal(e.body, &r) == nil && r.Error.Reason != "" {
		return fmt.Sprintf("%s: %s: %s", e.what, r.Error.Type, r.Error.Reason)
	}
	return fmt.Sprintf("%s: HTTP %d: %s", e.what, e.status, abbrev(string(e.body)))
}

func (s *searchStore) prepare(ctx context.Context, src *endpoint, opts Options, tables []*table) error {
	rename(opts, s.engine, tables)
	for _, t := range tables {
		t.to = strings.ToLower(t.out())
		s.keys[t] = keyIndexes(t)
	}
	problems := docNameProblems(tables, func(n string) string { return n }, indexNameProblem, s.fieldNameProblem)
	problems = append(problems, docRuleProblems(tables)...)
	var more []string
	s.types, more = docTypes(tables, opts.Types, func(typ string) error {
		if !searchType.MatchString(typ) {
			return fmt.Errorf("%q is not an %s field type", typ, s.engine)
		}
		return nil
	})
	if problems = append(problems, more...); len(problems) > 0 {
		return fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	if s.check = opts.check; s.check {
		return nil
	}
	return s.ensureIndex(ctx, StateTable, map[string]any{
		"job": map[string]any{"type": "keyword"}, "tbl": map[string]any{"type": "keyword"},
		"done": map[string]any{"type": "boolean"}, "last_key": map[string]any{"type": "keyword", "index": false, "doc_values": false},
		"row_count": map[string]any{"type": "long"}, "updated_at": map[string]any{"type": "date"},
	})
}

func indexNameProblem(n string) string {
	if n == "." || n == ".." || len(n) > 255 || strings.ContainsAny(n, `\/*?"<>| ,#:`) || strings.IndexAny(n, "-_+") == 0 {
		return fmt.Sprintf("%q is not a valid index name; rename the table or pick it with --names", n)
	}
	return ""
}

var searchMetaFields = []string{"_id", "_index", "_source", "_routing", "_ignored", "_seq_no", "_primary_term",
	"_version", "_field_names", "_doc_count", "_tier", "_data_stream_timestamp", "_ignored_source", "_nested_path"}

func (s *searchStore) fieldNameProblem(n string) string {
	switch {
	case strings.Contains(n, "."):
		return fmt.Sprintf("%s reads a dot in the field name %q as a nested object; rename the column or use --names convention", s.engine, n)
	case slices.Contains(searchMetaFields, n):
		return fmt.Sprintf("%s is a metadata field in %s; rename the column", n, s.engine)
	}
	return ""
}

func (s *searchStore) ensureIndex(ctx context.Context, name string, props map[string]any) error {
	status, _, err := s.do(ctx, http.MethodHead, "/"+url.PathEscape(name), nil)
	if err != nil || status != http.StatusNotFound {
		return err
	}
	body, err := json.Marshal(map[string]any{"mappings": map[string]any{"properties": props}})
	if err != nil {
		return err
	}
	_, _, err = s.do(ctx, http.MethodPut, "/"+url.PathEscape(name), body)
	var se *searchError
	if errors.As(err, &se) && bytes.Contains(se.body, []byte("resource_already_exists_exception")) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create index %s: %w", name, err)
	}
	return nil
}

func (s *searchStore) reset(ctx context.Context, tbl string) error {
	return s.saveState(ctx, tbl, false, nil, 0)
}

func (s *searchStore) createTables(ctx context.Context, tables []*table) error {
	if s.check {
		return nil
	}
	for _, t := range tables {
		props := map[string]any{}
		for _, c := range t.cols {
			props[c.out()] = s.mapping(c)
		}
		if err := s.ensureIndex(ctx, t.out(), props); err != nil {
			return err
		}
		if t.grow {
			if err := s.addFields(ctx, t, props); err != nil {
				return err
			}
		}
	}
	return nil
}

// addFields maps the fields of props that t's index does not have yet: the
// columns the table gained on the source. The rows copied before lack them,
// so the table's checkpoint is reset first and t.recopy set.
func (s *searchStore) addFields(ctx context.Context, t *table, props map[string]any) error {
	index := t.out()
	path := "/" + url.PathEscape(index) + "/_mapping"
	_, out, err := s.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	var m map[string]struct {
		Mappings struct {
			Properties map[string]json.RawMessage `json:"properties"`
		} `json:"mappings"`
	}
	if err := json.Unmarshal(out, &m); err != nil {
		return err
	}
	missing := map[string]any{}
	for name, p := range props {
		if _, ok := m[index].Mappings.Properties[name]; !ok {
			missing[name] = p
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if err := s.reset(ctx, t.id()); err != nil {
		return err
	}
	t.recopy = true
	body, err := json.Marshal(map[string]any{"properties": missing})
	if err != nil {
		return err
	}
	if _, _, err := s.do(ctx, http.MethodPut, path, body); err != nil {
		return fmt.Errorf("map the new fields of %s: %w", index, err)
	}
	return nil
}

// mapping is the field mapping a column gets in a new index.
func (s *searchStore) mapping(c *column) map[string]any {
	if typ, ok := s.types[c]; ok {
		return map[string]any{"type": typ}
	}
	switch c.kind {
	case kindBool:
		return map[string]any{"type": "boolean"}
	case kindInt16:
		return map[string]any{"type": "short"}
	case kindInt32:
		return map[string]any{"type": "integer"}
	case kindInt64:
		return map[string]any{"type": "long"}
	case kindDecimal:
		if scaledDecimal(c) {
			return map[string]any{"type": "scaled_float", "scaling_factor": pow10(c.scale)}
		}
	case kindFloat32:
		return map[string]any{"type": "float"}
	case kindFloat64:
		return map[string]any{"type": "double"}
	case kindString:
		return map[string]any{"type": "text", "fields": map[string]any{"keyword": map[string]any{"type": "keyword", "ignore_above": 256}}}
	case kindBytes:
		return map[string]any{"type": "binary"}
	case kindDate, kindTimestamp, kindTimestampTZ:
		return map[string]any{"type": "date"}
	case kindJSON:
		return map[string]any{"type": "object", "enabled": false}
	}
	return map[string]any{"type": "keyword"}
}

// scaledDecimal says a decimal column fits a scaled_float: its digits fit
// the long a scaled_float keeps.
func scaledDecimal(c *column) bool { return c.prec > 0 && c.prec <= 18 }

func pow10(n int) float64 {
	f := 1.0
	for range n {
		f *= 10
	}
	return f
}

var searchType = regexp.MustCompile(`^[a-z_]+$`)

var jsonNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?$`)

var searchTextTypes = []string{"keyword", "text", "wildcard", "match_only_text", "constant_keyword", "search_as_you_type"}

// value appends column c's canonical value v as JSON.
func (s *searchStore) value(buf []byte, c *column, v any) ([]byte, error) {
	if v == nil {
		return append(buf, "null"...), nil
	}
	typ, override := s.types[c]
	if override && slices.Contains(searchTextTypes, typ) {
		return appendJSONString(buf, textOf(c.kind, v)), nil
	}
	switch x := v.(type) {
	case bool:
		return strconv.AppendBool(buf, x), nil
	case int64:
		return strconv.AppendInt(buf, x, 10), nil
	case float64:
		b, err := json.Marshal(x)
		if err != nil {
			return nil, fmt.Errorf("%s: %v cannot be stored in %s; copy it as text with --type", c.name, x, s.engine)
		}
		return append(buf, b...), nil
	case string:
		switch {
		case c.kind == kindJSON:
			return append(buf, x...), nil
		case c.kind == kindDecimal && (override || scaledDecimal(c)) && jsonNumber.MatchString(x):
			return append(buf, x...), nil
		}
	}
	return appendJSONString(buf, textOf(c.kind, v)), nil
}

func appendJSONString(buf []byte, s string) []byte {
	b, _ := json.Marshal(s)
	return append(buf, b...)
}

// docID is the id of the document for a row with this canonical key.
func (s *searchStore) docID(t *table, key []any) (string, error) {
	var id string
	if len(key) == 1 {
		id = textOf(t.key[0].kind, key[0])
	} else {
		parts := make([]string, len(key))
		for i, v := range key {
			parts[i] = textOf(t.key[i].kind, v)
		}
		b, err := json.Marshal(parts)
		if err != nil {
			return "", err
		}
		id = string(b)
	}
	if len(id) > 512 {
		return "", fmt.Errorf("the primary key %s is longer than the 512 bytes a document id can be", abbrev(id))
	}
	return id, nil
}

// bulk sends ndjson lines in requests of about bulkBytes, retrying a
// request the cluster turned away as too busy.
type bulk struct {
	s   *searchStore
	buf []byte
}

func (b *bulk) add(ctx context.Context, action, index, id string, doc []byte) error {
	meta, err := json.Marshal(map[string]map[string]string{action: {"_index": index, "_id": id}})
	if err != nil {
		return err
	}
	b.buf = append(append(b.buf, meta...), '\n')
	if doc != nil {
		b.buf = append(append(b.buf, doc...), '\n')
	}
	if len(b.buf) >= bulkBytes {
		return b.flush(ctx)
	}
	return nil
}

func (b *bulk) flush(ctx context.Context) error {
	if len(b.buf) == 0 {
		return nil
	}
	for wait := time.Second; ; wait *= 2 {
		status, out, err := b.s.do(ctx, http.MethodPost, "/_bulk", b.buf)
		busy := status == http.StatusTooManyRequests
		if err == nil {
			busy, err = bulkResult(out)
		}
		if !busy || wait > 30*time.Second {
			if err == nil {
				b.buf = b.buf[:0]
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// bulkResult reads a _bulk response: busy says some item was turned away
// with 429, so the request is worth sending again.
func bulkResult(out []byte) (busy bool, err error) {
	var r struct {
		Errors bool
		Items  []map[string]struct {
			ID     string `json:"_id"`
			Status int
			Error  struct{ Type, Reason string }
		}
	}
	if err := json.Unmarshal(out, &r); err != nil {
		return false, fmt.Errorf("_bulk: %w", err)
	}
	if !r.Errors {
		return false, nil
	}
	for _, item := range r.Items {
		for action, res := range item {
			switch {
			case res.Status == http.StatusTooManyRequests:
				busy = true
			case res.Status >= 300 && (action != "delete" || res.Status != http.StatusNotFound):
				return false, fmt.Errorf("_bulk %s %s: %s: %s", action, res.ID, res.Error.Type, res.Error.Reason)
			}
		}
	}
	return busy, errors.New("_bulk: the cluster is too busy")
}

func (s *searchStore) addIndexes(context.Context, []*table) error { return nil }

func (s *searchStore) fork(context.Context) (store, error) { return nil, nil }

func (s *searchStore) pageSize(*table) int { return s.batch }

// addRows adds an index action for each row of page.
func (s *searchStore) addRows(ctx context.Context, b *bulk, t *table, page []any) error {
	var doc []byte
	for at := 0; at < len(page); at += len(t.cols) {
		id, err := s.docID(t, rowKey(s.keys[t], page, at))
		if err != nil {
			return err
		}
		if doc, err = s.doc(doc[:0], t, page, at); err != nil {
			return err
		}
		if err := b.add(ctx, "index", t.out(), id, doc); err != nil {
			return err
		}
	}
	return nil
}

// doc appends the document for the row starting at page[at].
func (s *searchStore) doc(buf []byte, t *table, page []any, at int) ([]byte, error) {
	buf = append(buf, '{')
	start := len(buf)
	var err error
	for i, c := range t.cols {
		if page[at+i] == nil {
			continue
		}
		if len(buf) > start {
			buf = append(buf, ',')
		}
		buf = appendJSONString(buf, c.out())
		buf = append(buf, ':')
		if buf, err = s.value(buf, c, page[at+i]); err != nil {
			return nil, err
		}
	}
	return append(buf, '}'), nil
}

func (s *searchStore) count(ctx context.Context, t *table) (int64, bool, error) {
	path := "/" + url.PathEscape(t.out())
	status, _, err := s.do(ctx, http.MethodPost, path+"/_refresh", nil)
	if err != nil || status == http.StatusNotFound {
		return 0, false, err
	}
	_, out, err := s.do(ctx, http.MethodGet, path+"/_count", nil)
	if err != nil {
		return 0, true, err
	}
	var r struct{ Count int64 }
	return r.Count, true, json.Unmarshal(out, &r)
}

func (s *searchStore) compare(ctx context.Context, t *table, page []any) ([]rowDiff, error) {
	per := len(t.cols)
	var ids []string
	for at := 0; at < len(page); at += per {
		id, err := s.docID(t, rowKey(s.keys[t], page, at))
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	body, err := json.Marshal(map[string]any{"ids": ids})
	if err != nil {
		return nil, err
	}
	_, out, err := s.do(ctx, http.MethodPost, "/"+url.PathEscape(t.out())+"/_mget", body)
	if err != nil {
		return nil, err
	}
	var r struct {
		Docs []struct {
			ID     string          `json:"_id"`
			Found  bool            `json:"found"`
			Source json.RawMessage `json:"_source"`
		}
	}
	if err := json.Unmarshal(out, &r); err != nil {
		return nil, err
	}
	got := map[string]json.RawMessage{}
	for _, d := range r.Docs {
		if d.Found {
			got[d.ID] = d.Source
		}
	}
	var diffs []rowDiff
	var doc []byte
	for row, id := range ids {
		src, ok := got[id]
		if !ok {
			diffs = append(diffs, rowDiff{row: row})
			continue
		}
		if doc, err = s.doc(doc[:0], t, page, row*per); err != nil {
			return nil, err
		}
		if bytes.Equal(doc, src) {
			continue
		}
		if what := docDiff(t, doc, src); what != "" {
			diffs = append(diffs, rowDiff{row: row, what: what})
		}
	}
	return diffs, nil
}

// docDiff names the first of t's fields in which the JSON documents want
// and got differ, with both values; "" when none does.
func docDiff(t *table, want, got []byte) string {
	var w, g map[string]any
	for _, x := range []struct {
		b []byte
		m *map[string]any
	}{{want, &w}, {got, &g}} {
		d := json.NewDecoder(bytes.NewReader(x.b))
		d.UseNumber()
		if err := d.Decode(x.m); err != nil {
			return "the document: " + err.Error()
		}
	}
	for _, c := range t.cols {
		a, inW := w[c.out()]
		b, inG := g[c.out()]
		if inW != inG || inW && !jsonEqual(a, b) {
			return fmt.Sprintf("%s: source %s, target %s", c.out(), fieldText(a, inW), fieldText(b, inG))
		}
	}
	return ""
}

func fieldText(v any, ok bool) string {
	if !ok {
		return "no field"
	}
	b, _ := json.Marshal(v)
	return abbrev(string(b))
}

func (s *searchStore) writePage(ctx context.Context, t *table, page []any, st state) error {
	b := &bulk{s: s}
	if err := s.addRows(ctx, b, t, page); err != nil {
		return err
	}
	if err := b.flush(ctx); err != nil {
		return err
	}
	key, err := encodedKey(st.lastKey)
	if err != nil {
		return err
	}
	return s.saveState(ctx, t.id(), st.done, key, st.rows)
}

func (s *searchStore) writeChanges(ctx context.Context, work []tableChanges, pos string, total int64) error {
	for _, wk := range work {
		if !wk.empty || wk.t.onDelete == "keep" {
			continue
		}
		path := "/" + url.PathEscape(wk.t.out())
		if _, _, err := s.do(ctx, http.MethodPost, path+"/_refresh", nil); err != nil {
			return err
		}
		if _, _, err := s.do(ctx, http.MethodPost, path+"/_delete_by_query?refresh=true&conflicts=proceed", []byte(`{"query":{"match_all":{}}}`)); err != nil {
			return fmt.Errorf("%s: %w", wk.t.id(), err)
		}
	}
	b := &bulk{s: s}
	for _, wk := range work {
		if wk.t.onDelete == "keep" {
			wk.gone = nil
		}
		for _, key := range wk.gone {
			id, err := s.docID(wk.t, key)
			if err != nil {
				return err
			}
			if err := b.add(ctx, "delete", wk.t.out(), id, nil); err != nil {
				return err
			}
		}
		if err := s.addRows(ctx, b, wk.t, wk.rows); err != nil {
			return fmt.Errorf("%s: %w", wk.t.id(), err)
		}
	}
	if err := b.flush(ctx); err != nil {
		return err
	}
	return s.saveState(ctx, changesRow, false, pos, total)
}

func (s *searchStore) saveState(ctx context.Context, tbl string, done bool, key any, rows int64) error {
	doc, err := json.Marshal(map[string]any{"job": s.job, "tbl": tbl, "done": done, "last_key": key, "row_count": rows, "updated_at": time.Now().UTC()})
	if err != nil {
		return err
	}
	_, _, err = s.do(ctx, http.MethodPut, "/"+StateTable+"/_doc/"+url.PathEscape(checkpointID(s.job, tbl)), doc)
	return err
}

func (s *searchStore) states(ctx context.Context) (map[string]state, error) {
	out := map[string]state{}
	status, _, err := s.do(ctx, http.MethodPost, "/"+StateTable+"/_refresh", nil)
	if err != nil || status == http.StatusNotFound {
		return out, err
	}
	q, err := json.Marshal(map[string]any{"size": 10000, "query": map[string]any{"term": map[string]any{"job": s.job}}})
	if err != nil {
		return nil, err
	}
	_, body, err := s.do(ctx, http.MethodPost, "/"+StateTable+"/_search", q)
	if err != nil {
		return nil, err
	}
	var r struct {
		Hits struct {
			Hits []struct {
				Source struct {
					Tbl       string    `json:"tbl"`
					Done      bool      `json:"done"`
					LastKey   *string   `json:"last_key"`
					RowCount  int64     `json:"row_count"`
					UpdatedAt time.Time `json:"updated_at"`
				} `json:"_source"`
			}
		}
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, err
	}
	for _, h := range r.Hits.Hits {
		src := h.Source
		st := state{done: src.Done, rows: src.RowCount, updated: src.UpdatedAt}
		if src.LastKey != nil {
			if src.Tbl == changesRow {
				st.pos = *src.LastKey
			} else if st.lastKey, err = decodeKey(*src.LastKey); err != nil {
				return nil, err
			}
		}
		out[src.Tbl] = st
	}
	return out, nil
}

func (s *searchStore) forget(ctx context.Context) error {
	q, err := json.Marshal(map[string]any{"query": map[string]any{"term": map[string]any{"job": s.job}}})
	if err != nil {
		return err
	}
	_, _, err = s.do(ctx, http.MethodPost, "/"+StateTable+"/_delete_by_query?refresh=true&conflicts=proceed", q)
	return err
}
