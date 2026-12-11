package datasync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"
)

// TableCheck is what Verify found for one table.
type TableCheck struct {
	Table string
	// Rows is how many rows of the source the job copies (after
	// Options.Where); Target, how many the target table holds.
	Rows, Target int64
	// Missing rows are not on the target, Different ones differ in a
	// copied column, and Extra ones are on the target but not the source.
	Missing, Different, Extra int64
	// Examples describe the first few differences.
	Examples []string
	// Problem is set when the table could not be compared at all.
	Problem string
}

// OK says the table matches.
func (c TableCheck) OK() bool {
	return c.Problem == "" && c.Missing == 0 && c.Different == 0 && c.Extra == 0
}

// Verify compares the source's tables with the target as the job copies
// them, with the same Tables, Exclude, Columns, Where, Add, Rename, Names
// and Types, row by row by primary key: a SQL table's columns, or the fields
// of an Elasticsearch, OpenSearch or MongoDB document. Columns of TargetAdd
// are not compared. Rows that change while Verify runs can show as
// different: run it when the source is quiet, or again on the tables it
// reports.
func Verify(ctx context.Context, opts Options) ([]TableCheck, error) {
	if opts.Batch <= 0 {
		opts.Batch = DefaultBatch
	}
	src, err := open(ctx, opts.Source, opts.SourceDialect)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}
	defer src.conn.Close()
	if opts.TargetURL != "" {
		return verifyDocs(ctx, src, opts)
	}
	dst, err := open(ctx, opts.Target, opts.TargetDialect)
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}
	defer dst.conn.Close()
	tables, err := verifiedTables(ctx, src, src.family != dst.family, opts)
	if err != nil {
		return nil, err
	}
	rename(opts, dst.family, tables)
	if problems := applyTypes(dst.family, tables, opts.Types); len(problems) > 0 {
		return nil, fmt.Errorf("cannot compare:\n  %s", strings.Join(problems, "\n  "))
	}
	fold, err := targetFolding(ctx, dst)
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}
	target, err := inspect(ctx, dst.conn, dst.family, true, schemas(tables, func(t *table) string { return t.dstSchema }))
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}
	var out []TableCheck
	for _, t := range tables {
		c, err := verifyTable(ctx, src, dst, t, target, fold, opts.Batch)
		if err != nil {
			return out, fmt.Errorf("%s: %w", t.id(), err)
		}
		out = append(out, c)
	}
	return out, nil
}

// verifiedTables are the source's tables the job copies, with its rules.
func verifiedTables(ctx context.Context, src *endpoint, cross bool, opts Options) ([]*table, error) {
	if len(opts.Schemas) > 0 && src.family == "sqlite" {
		return nil, errors.New("--schemas needs a PostgreSQL, MySQL or SQL Server source: SQLite has none")
	}
	all, err := inspect(ctx, src.conn, src.family, cross, opts.Schemas)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}
	tables, err := selectTables(all, opts.Tables, opts.Exclude, src.family)
	if err != nil {
		return nil, err
	}
	return tables, applyRules(ctx, src, tables, opts)
}

// docVerifier reads back what a document store holds, for Verify.
type docVerifier interface {
	// count is how many documents t's index or collection holds; exists is
	// false when there is none.
	count(ctx context.Context, t *table) (n int64, exists bool, err error)
	// compare reads the documents of page's rows and returns how each
	// differs from what the store writes for it.
	compare(ctx context.Context, t *table, page []any) ([]rowDiff, error)
}

// rowDiff is how the target differs for the row at index row of a page:
// what is empty when it has no such row.
type rowDiff struct {
	row  int
	what string
}

func verifyDocs(ctx context.Context, src *endpoint, opts Options) ([]TableCheck, error) {
	st, err := openDocStore(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}
	defer func() { _ = st.close() }()
	tables, err := verifiedTables(ctx, src, true, opts)
	if err != nil {
		return nil, err
	}
	opts.check = true
	if err := st.prepare(ctx, src, opts, tables); err != nil {
		return nil, err
	}
	v := st.(docVerifier)
	var out []TableCheck
	for _, t := range tables {
		check := TableCheck{Table: t.id()}
		var ok bool
		if check.Target, ok, err = v.count(ctx, t); err != nil {
			return out, fmt.Errorf("%s: %w", t.id(), err)
		}
		if !ok {
			check.Problem = "the target has no " + t.out()
		} else if err := compareRows(ctx, src, t, opts.Batch, &check, func(page []any) ([]rowDiff, error) { return v.compare(ctx, t, page) }); err != nil {
			return out, fmt.Errorf("%s: %w", t.id(), err)
		}
		out = append(out, check)
	}
	return out, nil
}

func verifyTable(ctx context.Context, src, dst *endpoint, t *table, target []*table, fold folding, batch int) (TableCheck, error) {
	check := TableCheck{Table: t.id()}
	i := slices.IndexFunc(target, func(e *table) bool { return fold.target(e, t) })
	if i < 0 {
		check.Problem = "the target has no table " + t.out()
		return check, nil
	}
	tt := target[i]
	probe := &table{schema: tt.schema, name: tt.name}
	for _, c := range t.cols {
		j := slices.IndexFunc(tt.cols, func(e *column) bool { return fold.columns(e.name) == fold.columns(c.out()) })
		if j < 0 || tt.cols[j].err != nil {
			check.Problem = "the target table has no usable column " + c.out()
			return check, nil
		}
		probe.cols = append(probe.cols, tt.cols[j])
	}
	for _, k := range t.key {
		probe.key = append(probe.key, probe.cols[slices.Index(t.cols, k)])
	}
	w, err := newWriter(dst, src.family, t, targetSpecs(t, target, fold), batch)
	if err != nil {
		return check, err
	}
	if err := dst.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+srcRef(dst.family, tt)).Scan(&check.Target); err != nil {
		return check, err
	}
	keyIdx := keyIndexes(t)
	precise := precision(dst.family)
	limit := min(batch, maxParams(dst.family)/len(t.key), 500)
	err = compareRows(ctx, src, t, limit, &check, func(page []any) ([]rowDiff, error) {
		per := len(t.cols)
		var keys [][]any
		for at := 0; at < len(page); at += per {
			keys = append(keys, rowKey(keyIdx, page, at))
		}
		got, err := w.readTarget(ctx, probe, keyIdx, keys)
		if err != nil {
			return nil, err
		}
		var diffs []rowDiff
		for r, key := range keys {
			g, ok := got[keyText(t, key)]
			if !ok {
				diffs = append(diffs, rowDiff{row: r})
				continue
			}
			for j, c := range t.cols {
				want, k := page[r*per+j], c.kind
				if c.dst != nil {
					if want, err = convert(dst.family, c.kind, want, c.dst); err != nil {
						return nil, err
					}
					k = c.dst.kind
				}
				if !sameValue(k, want, g[j], precise) {
					diffs = append(diffs, rowDiff{row: r, what: fmt.Sprintf("%s: source %s, target %s", c.out(), abbrev(fmt.Sprint(want)), abbrev(fmt.Sprint(g[j])))})
					break
				}
			}
		}
		return diffs, nil
	})
	return check, err
}

// compareRows reads t's rows from the source, limit at a time, has compare
// tell how the target differs for each page, and counts it all in check.
func compareRows(ctx context.Context, src *endpoint, t *table, limit int, check *TableCheck, compare func(page []any) ([]rowDiff, error)) error {
	keyIdx := keyIndexes(t)
	first, err := src.conn.PrepareContext(ctx, pageQuery(src.family, t, true, limit))
	if err != nil {
		return err
	}
	defer func() { _ = first.Close() }()
	next, err := src.conn.PrepareContext(ctx, pageQuery(src.family, t, false, limit))
	if err != nil {
		return err
	}
	defer func() { _ = next.Close() }()
	per := len(t.cols)
	var after []any
	for {
		var args []any
		stmt := first
		if after != nil {
			stmt = next
			for i, v := range after {
				args = append(args, keyArg(src.family, t.key[i].kind, t.key[i].native, v))
			}
			args = keyArgs(args)
		}
		rows, err := stmt.QueryContext(ctx, args...)
		if err != nil {
			return err
		}
		page, last, err := readPage(rows, t, keyIdx)
		if err != nil {
			return err
		}
		n := len(page) / per
		check.Rows += int64(n)
		diffs, err := compare(page)
		if err != nil {
			return err
		}
		for _, d := range diffs {
			key := rowKey(keyIdx, page, d.row*per)
			if d.what == "" {
				check.Missing++
				check.note("missing " + showKey(t, key))
			} else {
				check.Different++
				check.note(showKey(t, key) + " differs in " + d.what)
			}
		}
		if n < limit {
			break
		}
		after = last
	}
	check.Extra = max(0, check.Target-(check.Rows-check.Missing))
	if check.Extra > 0 {
		check.note(fmt.Sprintf("%d rows on the target that the source does not have", check.Extra))
	}
	return nil
}

func (c *TableCheck) note(s string) {
	if len(c.Examples) < 5 {
		c.Examples = append(c.Examples, s)
	}
}

// readTarget reads the target's rows with these canonical keys, by
// keyText, each as the values of probe's columns.
func (w *writer) readTarget(ctx context.Context, probe *table, keyIdx []int, keys [][]any) (map[string][]any, error) {
	out := map[string][]any{}
	if len(keys) == 0 {
		return out, nil
	}
	var args []any
	for _, key := range keys {
		for j, v := range key {
			b, err := w.value(keyIdx[j], v)
			if err != nil {
				return nil, err
			}
			args = append(args, keyArg(w.dst.family, w.t.cols[keyIdx[j]].kind, w.types[keyIdx[j]], b))
		}
	}
	names := make([]string, len(keyIdx))
	casts := make([]string, len(keyIdx))
	for j, i := range keyIdx {
		names[j], casts[j] = probe.cols[i].name, w.types[i]
	}
	if w.dst.family != "sqlserver" {
		casts = nil
	}
	q := "SELECT " + selectList(w.dst.family, probe) + " FROM " + srcRef(w.dst.family, probe) + " WHERE " + keyMatch(w.dst.family, names, len(keys), casts)
	rows, err := w.dst.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	vals, _, err := readPage(rows, probe, nil)
	if err != nil {
		return nil, err
	}
	per := len(probe.cols)
	for at := 0; at < len(vals); at += per {
		out[keyText(w.t, rowKey(keyIdx, vals, at))] = vals[at : at+per]
	}
	return out, nil
}

// keyText is how Verify matches a source key with a target key, whose
// values the two engines may give in different forms.
func keyText(t *table, key []any) string {
	parts := make([]string, len(key))
	for i, v := range key {
		k := t.key[i].kind
		switch {
		case v == nil:
		case k == kindDecimal:
			if r, err := ratOf(fmt.Sprint(v)); err == nil {
				parts[i] = ratText(r)
				continue
			}
		case k == kindUUID:
			parts[i] = strings.ToLower(strings.TrimSpace(fmt.Sprint(v)))
			continue
		}
		if tm, ok := v.(time.Time); ok {
			parts[i] = tm.UTC().Format(time.RFC3339Nano)
			continue
		}
		parts[i] = textOf(k, v)
	}
	return strings.Join(parts, "\x00")
}

func showKey(t *table, key []any) string {
	parts := make([]string, len(key))
	for i, v := range key {
		parts[i] = t.key[i].name + "=" + textOf(t.key[i].kind, v)
	}
	return "row " + strings.Join(parts, ",")
}

// sameValue compares a value read back from the target with the canonical
// value written to the source, by the source column's kind. Times may differ
// by less than tol, the target's precision.
func sameValue(k kind, want, got any, tol time.Duration) bool {
	if want == nil || got == nil {
		return want == nil && got == nil
	}
	switch k {
	case kindDecimal:
		a, ok1 := new(big.Rat).SetString(fmt.Sprint(want))
		b, ok2 := new(big.Rat).SetString(fmt.Sprint(got))
		return ok1 && ok2 && a.Cmp(b) == 0
	case kindBytes:
		g, ok := got.([]byte)
		return ok && bytes.Equal(want.([]byte), g)
	case kindDate, kindTimestamp, kindTimestampTZ:
		g, ok := got.(time.Time)
		if !ok {
			return false
		}
		d := want.(time.Time).Sub(g)
		return d == 0 || d.Abs() < tol
	case kindTime:
		w, _ := toTimeOfDay(want)
		g, err := toTimeOfDay(got)
		return err == nil && w == g
	case kindJSON:
		s, ok := got.(string)
		return ok && sameJSON(want.(string), s)
	case kindUUID:
		s, ok := got.(string)
		return ok && strings.EqualFold(want.(string), strings.TrimSpace(s))
	}
	return want == got
}

func sameJSON(a, b string) bool {
	if a == b {
		return true
	}
	var x, y any
	da, db := json.NewDecoder(strings.NewReader(a)), json.NewDecoder(strings.NewReader(b))
	da.UseNumber()
	db.UseNumber()
	if da.Decode(&x) != nil || db.Decode(&y) != nil {
		return false
	}
	return jsonEqual(x, y)
}

func jsonEqual(x, y any) bool {
	switch a := x.(type) {
	case json.Number:
		b, ok := y.(json.Number)
		if !ok {
			return false
		}
		ra, ok1 := new(big.Rat).SetString(string(a))
		rb, ok2 := new(big.Rat).SetString(string(b))
		return ok1 && ok2 && ra.Cmp(rb) == 0
	case map[string]any:
		b, ok := y.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for k, v := range a {
			w, ok := b[k]
			if !ok || !jsonEqual(v, w) {
				return false
			}
		}
		return true
	case []any:
		b, ok := y.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i := range a {
			if !jsonEqual(a[i], b[i]) {
				return false
			}
		}
		return true
	}
	return x == y
}

func precision(family string) time.Duration {
	switch family {
	case "postgres", "mysql":
		return time.Microsecond
	}
	return 0
}
