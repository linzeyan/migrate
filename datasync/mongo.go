package datasync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// mongoStore writes to MongoDB: one collection per table, with the row's
// primary key as _id.
type mongoStore struct {
	client  *mongo.Client
	db      *mongo.Database
	job     string
	batch   int
	types   map[*column]string
	keys    map[*table][]int
	ordered *options.BulkWriteOptionsBuilder
	// fields are the fields each table's documents get, by source table,
	// kept in its checkpoint: a collection has no schema to tell which
	// columns an earlier run copied.
	fields map[string][]string
	check  bool
}

func openMongoStore(ctx context.Context, opts Options) (*mongoStore, error) {
	u, err := url.Parse(opts.TargetURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", redactURLError(err))
	}
	name := strings.TrimPrefix(u.Path, "/")
	if name == "" {
		return nil, errors.New("the MongoDB URL names no database: mongodb://host/database")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(opts.TargetURL))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.WithoutCancel(ctx))
		return nil, err
	}
	return &mongoStore{
		client: client, db: client.Database(name), job: opts.Job, batch: opts.Batch, keys: map[*table][]int{}, fields: map[string][]string{},
		ordered: options.BulkWrite().SetOrdered(false),
	}, nil
}

func (s *mongoStore) family() string { return "mongodb" }

func (s *mongoStore) close() error { return s.client.Disconnect(context.Background()) }

func (s *mongoStore) prepare(_ context.Context, _ *endpoint, opts Options, tables []*table) error {
	rename(opts, "mongodb", tables)
	for _, t := range tables {
		s.keys[t] = keyIndexes(t)
	}
	problems := docRuleProblems(tables)
	problems = append(problems, docNameProblems(tables, func(n string) string { return n }, func(n string) string {
		if strings.ContainsAny(n, "$\x00") || strings.HasPrefix(n, "system.") {
			return fmt.Sprintf("%q is not a valid collection name; rename the table or pick it with --names", n)
		}
		return ""
	}, func(n string) string {
		switch {
		case n == "_id":
			return "_id holds the primary key in MongoDB; rename the column"
		case strings.HasPrefix(n, "$") || strings.ContainsAny(n, ".\x00"):
			return fmt.Sprintf("MongoDB field names cannot start with $ or hold a dot: %q; rename the column or use --names convention", n)
		}
		return ""
	})...)
	var more []string
	s.types, more = docTypes(tables, opts.Types, func(typ string) error {
		if typ != "string" {
			return fmt.Errorf("MongoDB columns take --type string only, not %q", typ)
		}
		return nil
	})
	if problems = append(problems, more...); len(problems) > 0 {
		return fmt.Errorf("cannot copy:\n  %s", strings.Join(problems, "\n  "))
	}
	s.check = opts.check
	return nil
}

func (s *mongoStore) reset(ctx context.Context, tbl string) error {
	return s.saveState(ctx, tbl, false, nil, 0)
}

// clearUnique deletes the documents that hold a value of a unique index
// one of rows is about to take, as the SQL stores do.
func (s *mongoStore) clearUnique(ctx context.Context, t *table, rows []any) error {
	per := len(t.cols)
	for _, ix := range t.indexes {
		if !ix.unique || ix.problem != "" {
			continue
		}
		var or bson.A
		for at := 0; at < len(rows); at += per {
			match := bson.D{}
			for i, n := range ix.cols {
				c := t.col(n)
				v := rows[at+slices.Index(t.cols, c)]
				if v == nil {
					match = nil
					break
				}
				x, err := s.value(t, c, v)
				if err != nil {
					return err
				}
				match = append(match, bson.E{Key: ix.to[i], Value: x})
			}
			if match != nil {
				or = append(or, match)
			}
		}
		if len(or) == 0 {
			continue
		}
		if _, err := s.db.Collection(t.out()).DeleteMany(ctx, bson.D{{Key: "$or", Value: or}}); err != nil {
			return fmt.Errorf("%s: index %s: %w", t.id(), ix.name, err)
		}
	}
	return nil
}

// createIndexes creates t's indexes that can be copied, noting the ones
// MongoDB refuses. A unique index only covers documents that have all its
// fields, as a SQL NULL leaves a field out and a unique index elsewhere
// holds any number of NULLs.
func (s *mongoStore) createIndexes(ctx context.Context, t *table) {
	for _, ix := range t.indexes {
		if ix.problem != "" {
			continue
		}
		keys, present := bson.D{}, bson.D{}
		for _, n := range ix.to {
			keys = append(keys, bson.E{Key: n, Value: 1})
			present = append(present, bson.E{Key: n, Value: bson.D{{Key: "$exists", Value: true}}})
		}
		o := options.Index().SetName(ix.name)
		if ix.unique {
			o.SetUnique(true).SetPartialFilterExpression(present)
		}
		if _, err := s.db.Collection(t.out()).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: keys, Options: o}); err != nil {
			t.notes = append(t.notes, fmt.Sprintf("index %s is not copied: MongoDB refused it: %v", ix.name, err))
		}
	}
}

// createTables notes each table's fields and, for a table an earlier run
// copied with fewer, resets its checkpoint and sets t.recopy.
func (s *mongoStore) createTables(ctx context.Context, tables []*table) error {
	if s.check {
		return nil
	}
	for _, t := range tables {
		var names []string
		for _, c := range t.cols {
			names = append(names, c.out())
		}
		s.fields[t.id()] = names
		if !t.grow {
			continue
		}
		var cp struct {
			Fields []string `bson:"fields"`
		}
		err := s.db.Collection(StateTable).FindOne(ctx, bson.D{{Key: "_id", Value: checkpointID(s.job, t.id())}}).Decode(&cp)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		if cp.Fields != nil && slices.ContainsFunc(names, func(n string) bool { return !slices.Contains(cp.Fields, n) }) {
			if err := s.reset(ctx, t.id()); err != nil {
				return err
			}
			t.recopy = true
		}
	}
	return nil
}

func (s *mongoStore) addIndexes(ctx context.Context, tables []*table) error {
	for _, t := range tables {
		s.createIndexes(ctx, t)
	}
	return nil
}

func (s *mongoStore) fork(context.Context) (store, error) { return nil, nil }

func (s *mongoStore) pageSize(*table) int { return s.batch }

// value is column c's canonical value v as MongoDB keeps it.
func (s *mongoStore) value(t *table, c *column, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	if s.types[c] == "string" {
		return textOf(c.kind, v), nil
	}
	switch c.kind {
	case kindInt16, kindInt32:
		return int32(v.(int64)), nil
	case kindDecimal:
		if c.prec > 0 && c.prec <= 34 {
			d, err := bson.ParseDecimal128(v.(string))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", c.name, err)
			}
			return d, nil
		}
	case kindBytes:
		return bson.Binary{Data: v.([]byte)}, nil
	case kindDate, kindTimestamp, kindTimestampTZ:
		tm := v.(time.Time)
		if tm.Nanosecond()%int(time.Millisecond) != 0 {
			return nil, fmt.Errorf("%s: %s is finer than the milliseconds a MongoDB date holds; copy it as text with --type %s.%s=string",
				c.name, textOf(c.kind, tm), t.id(), c.name)
		}
		return bson.NewDateTimeFromTime(tm), nil
	case kindJSON:
		d := json.NewDecoder(strings.NewReader(v.(string)))
		d.UseNumber()
		out, err := jsonToBSON(d)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", c.name, err)
		}
		return out, nil
	}
	return v, nil
}

// jsonToBSON reads the next JSON value from d, keeping the order of object
// keys and every digit of a number: a number a double cannot hold exactly
// becomes a Decimal128, or its text when that cannot hold it either.
func jsonToBSON(d *json.Decoder) (any, error) {
	tok, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch x := tok.(type) {
	case json.Delim:
		if x == '[' {
			arr := bson.A{}
			for d.More() {
				v, err := jsonToBSON(d)
				if err != nil {
					return nil, err
				}
				arr = append(arr, v)
			}
			_, err := d.Token()
			return arr, err
		}
		doc := bson.D{}
		for d.More() {
			k, err := d.Token()
			if err != nil {
				return nil, err
			}
			v, err := jsonToBSON(d)
			if err != nil {
				return nil, err
			}
			doc = append(doc, bson.E{Key: k.(string), Value: v})
		}
		_, err := d.Token()
		return doc, err
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, nil
		}
		f, ferr := x.Float64()
		exact, _ := new(big.Rat).SetString(string(x))
		back, _ := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64))
		if ferr == nil && exact != nil && back != nil && exact.Cmp(back) == 0 {
			return f, nil
		}
		if dec, err := bson.ParseDecimal128(string(x)); err == nil {
			return dec, nil
		}
		return string(x), nil
	}
	return tok, nil
}

// docID is the _id of the document for a row with this canonical key: the
// key's value, or a document of the key's columns.
func (s *mongoStore) docID(t *table, key []any) (any, error) {
	if len(key) == 1 {
		return s.value(t, t.key[0], key[0])
	}
	id := make(bson.D, len(key))
	for i, v := range key {
		x, err := s.value(t, t.key[i], v)
		if err != nil {
			return nil, err
		}
		id[i] = bson.E{Key: t.key[i].out(), Value: x}
	}
	return id, nil
}

func (s *mongoStore) rowModels(t *table, page []any, models []mongo.WriteModel) ([]mongo.WriteModel, error) {
	for at := 0; at < len(page); at += len(t.cols) {
		id, doc, err := s.doc(t, page, at)
		if err != nil {
			return nil, err
		}
		models = append(models, mongo.NewReplaceOneModel().SetFilter(bson.D{{Key: "_id", Value: id}}).SetReplacement(doc).SetUpsert(true))
	}
	return models, nil
}

// doc is the _id and the document for the row starting at page[at].
func (s *mongoStore) doc(t *table, page []any, at int) (any, bson.D, error) {
	id, err := s.docID(t, rowKey(s.keys[t], page, at))
	if err != nil {
		return nil, nil, err
	}
	doc := make(bson.D, 0, len(t.cols)+1)
	doc = append(doc, bson.E{Key: "_id", Value: id})
	for i, c := range t.cols {
		if page[at+i] == nil {
			continue
		}
		v, err := s.value(t, c, page[at+i])
		if err != nil {
			return nil, nil, err
		}
		doc = append(doc, bson.E{Key: c.out(), Value: v})
	}
	return id, doc, nil
}

func (s *mongoStore) count(ctx context.Context, t *table) (int64, bool, error) {
	names, err := s.db.ListCollectionNames(ctx, bson.D{{Key: "name", Value: t.out()}})
	if err != nil || len(names) == 0 {
		return 0, false, err
	}
	n, err := s.db.Collection(t.out()).CountDocuments(ctx, bson.D{})
	return n, true, err
}

func (s *mongoStore) compare(ctx context.Context, t *table, page []any) ([]rowDiff, error) {
	per := len(t.cols)
	var ids bson.A
	var docs []bson.D
	for at := 0; at < len(page); at += per {
		id, doc, err := s.doc(t, page, at)
		if err != nil {
			return nil, err
		}
		ids, docs = append(ids, id), append(docs, doc)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	cur, err := s.db.Collection(t.out()).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	if err != nil {
		return nil, err
	}
	var found []bson.Raw
	if err := cur.All(ctx, &found); err != nil {
		return nil, err
	}
	got := map[string]bson.Raw{}
	for _, d := range found {
		got[rawText(d.Lookup("_id"))] = d
	}
	var diffs []rowDiff
	for row, doc := range docs {
		want, err := bsonValue(doc[0].Value)
		if err != nil {
			return nil, err
		}
		g, ok := got[rawText(want)]
		if !ok {
			diffs = append(diffs, rowDiff{row: row})
			continue
		}
		fields := map[string]any{}
		for _, e := range doc[1:] {
			fields[e.Key] = e.Value
		}
		for _, c := range t.cols {
			x, inW := fields[c.out()]
			y, err := g.LookupErr(c.out())
			inG := err == nil
			var w bson.RawValue
			if inW {
				if w, err = bsonValue(x); err != nil {
					return nil, err
				}
			}
			if inW != inG || inW && (w.Type != y.Type || !bytes.Equal(w.Value, y.Value)) {
				diffs = append(diffs, rowDiff{row: row, what: fmt.Sprintf("%s: source %s, target %s", c.out(), bsonText(w, inW), bsonText(y, inG))})
				break
			}
		}
	}
	return diffs, nil
}

func bsonValue(v any) (bson.RawValue, error) {
	if v == nil {
		return bson.RawValue{Type: bson.TypeNull}, nil
	}
	typ, data, err := bson.MarshalValue(v)
	return bson.RawValue{Type: typ, Value: data}, err
}

// rawText is a BSON value's type and bytes, equal only for the same value
// of the same type.
func rawText(v bson.RawValue) string { return string(rune(v.Type)) + string(v.Value) }

func bsonText(v bson.RawValue, ok bool) string {
	if !ok {
		return "no field"
	}
	var x any
	if err := v.Unmarshal(&x); err != nil {
		return abbrev(v.String())
	}
	return abbrev(fmt.Sprint(x))
}

func (s *mongoStore) write(ctx context.Context, t *table, models []mongo.WriteModel) error {
	if len(models) == 0 {
		return nil
	}
	if _, err := s.db.Collection(t.out()).BulkWrite(ctx, models, s.ordered); err != nil {
		return fmt.Errorf("%s: %w", t.id(), err)
	}
	return nil
}

func (s *mongoStore) writePage(ctx context.Context, t *table, page []any, st state) error {
	models, err := s.rowModels(t, page, nil)
	if err != nil {
		return err
	}
	if err := s.write(ctx, t, models); err != nil {
		return err
	}
	key, err := encodedKey(st.lastKey)
	if err != nil {
		return err
	}
	return s.saveState(ctx, t.id(), st.done, key, st.rows)
}

func (s *mongoStore) writeChanges(ctx context.Context, work []tableChanges, pos string, total int64) error {
	for _, wk := range work {
		if wk.t.onDelete == "keep" {
			wk.empty, wk.gone = false, nil
		}
		if wk.empty {
			if _, err := s.db.Collection(wk.t.out()).DeleteMany(ctx, bson.D{}); err != nil {
				return fmt.Errorf("%s: %w", wk.t.id(), err)
			}
		}
		if err := s.clearUnique(ctx, wk.t, wk.rows); err != nil {
			return err
		}
		var models []mongo.WriteModel
		for _, key := range wk.gone {
			id, err := s.docID(wk.t, key)
			if err != nil {
				return fmt.Errorf("%s: %w", wk.t.id(), err)
			}
			models = append(models, mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "_id", Value: id}}))
		}
		models, err := s.rowModels(wk.t, wk.rows, models)
		if err != nil {
			return fmt.Errorf("%s: %w", wk.t.id(), err)
		}
		if err := s.write(ctx, wk.t, models); err != nil {
			return err
		}
	}
	return s.saveState(ctx, changesRow, false, pos, total)
}

func (s *mongoStore) saveState(ctx context.Context, tbl string, done bool, key any, rows int64) error {
	doc := bson.D{
		{Key: "job", Value: s.job}, {Key: "tbl", Value: tbl}, {Key: "done", Value: done},
		{Key: "last_key", Value: key}, {Key: "row_count", Value: rows}, {Key: "updated_at", Value: time.Now().UTC()},
	}
	if f, ok := s.fields[tbl]; ok {
		doc = append(doc, bson.E{Key: "fields", Value: f})
	}
	_, err := s.db.Collection(StateTable).ReplaceOne(ctx, bson.D{{Key: "_id", Value: checkpointID(s.job, tbl)}}, doc, options.Replace().SetUpsert(true))
	return err
}

func (s *mongoStore) states(ctx context.Context) (map[string]state, error) {
	cur, err := s.db.Collection(StateTable).Find(ctx, bson.D{{Key: "job", Value: s.job}})
	if err != nil {
		return nil, err
	}
	var docs []struct {
		Tbl       string    `bson:"tbl"`
		Done      bool      `bson:"done"`
		LastKey   *string   `bson:"last_key"`
		RowCount  int64     `bson:"row_count"`
		UpdatedAt time.Time `bson:"updated_at"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := map[string]state{}
	for _, d := range docs {
		st := state{done: d.Done, rows: d.RowCount, updated: d.UpdatedAt.UTC()}
		if d.LastKey != nil {
			if d.Tbl == changesRow {
				st.pos = *d.LastKey
			} else if st.lastKey, err = decodeKey(*d.LastKey); err != nil {
				return nil, err
			}
		}
		out[d.Tbl] = st
	}
	return out, nil
}

func (s *mongoStore) forget(ctx context.Context) error {
	_, err := s.db.Collection(StateTable).DeleteMany(ctx, bson.D{{Key: "job", Value: s.job}})
	return err
}
