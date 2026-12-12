package diff

import (
	"maps"
	"slices"
	"strings"
)

type schemaModel struct {
	tables  map[string]*table
	enums   map[string][]string
	objects []*object
	types   []*object
}

type table struct {
	name    string
	columns []*column
	pkName  string
	pkType  string
	pk      []string
	indexes map[string]*index
	checks  map[string]string
	fks     map[string]string
	sql     string
	auto    bool
}

type column struct {
	name, typ, def, extra string
	defName               string
	null                  bool
}

type index struct {
	name, def, con, sql string
	unique              bool
}

func (c *column) same(o *column) bool {
	return strings.EqualFold(c.typ, o.typ) && c.null == o.null && c.def == o.def && c.extra == o.extra
}

func (ix *index) same(o *index) bool {
	return ix.unique == o.unique && ix.def == o.def
}

func (t *table) column(name string) *column {
	i := slices.IndexFunc(t.columns, func(c *column) bool { return c.name == name })
	if i < 0 {
		return nil
	}
	return t.columns[i]
}

func newTable(name string) *table {
	return &table{name: name, indexes: map[string]*index{}, checks: map[string]string{}, fks: map[string]string{}}
}

func (s *schemaModel) table(name string) *table {
	t := s.tables[name]
	if t == nil {
		t = newTable(name)
		s.tables[name] = t
	}
	return t
}

func sortedKeys[V any](m map[string]V) []string {
	return slices.Sorted(maps.Keys(m))
}

type ddl interface {
	createTable(t *table) string
	dropTable(t string) string
	addColumn(t string, c *column) string
	dropColumn(t, c string) string
	alterColumn(t string, from, to *column) []string
	primaryKey(t string, from, to *table) (drop, add []string)
	createIndex(t string, ix *index) string
	dropIndex(t string, ix *index) string
	addConstraint(t, name, def string) string
	dropForeignKey(t, name string) string
	dropCheck(t, name string) string
}

type typeDDL interface {
	types(from, to *schemaModel) (before, after []string, transactional bool)
}

func planTables(d ddl, from, to *schemaModel) ([]string, bool) {
	var dropFKs, drops, dropTables, creates, alters, adds, addFKs []string
	var typesBefore, typesAfter []string
	transactional := true
	if td, ok := d.(typeDDL); ok {
		typesBefore, typesAfter, transactional = td.types(from, to)
	}
	for _, name := range sortedKeys(from.tables) {
		ft, tt := from.tables[name], to.tables[name]
		for _, fk := range sortedKeys(ft.fks) {
			if tt == nil || tt.fks[fk] != ft.fks[fk] {
				dropFKs = append(dropFKs, d.dropForeignKey(name, fk))
			}
		}
		if tt == nil {
			dropTables = append(dropTables, d.dropTable(name))
			continue
		}
		for _, ck := range sortedKeys(ft.checks) {
			if tt.checks[ck] != ft.checks[ck] {
				drops = append(drops, d.dropCheck(name, ck))
			}
		}
		for _, n := range sortedKeys(ft.indexes) {
			if ix, ok := tt.indexes[n]; !ok || !ix.same(ft.indexes[n]) {
				drops = append(drops, d.dropIndex(name, ft.indexes[n]))
			}
		}
	}
	for _, name := range sortedKeys(to.tables) {
		ft, tt := from.tables[name], to.tables[name]
		if ft == nil {
			creates = append(creates, d.createTable(tt))
			for _, n := range sortedKeys(tt.indexes) {
				adds = append(adds, d.createIndex(name, tt.indexes[n]))
			}
			for _, fk := range sortedKeys(tt.fks) {
				addFKs = append(addFKs, d.addConstraint(name, fk, tt.fks[fk]))
			}
			continue
		}
		pkChanged := ft.pkName != tt.pkName || ft.pkType != tt.pkType || !slices.Equal(ft.pk, tt.pk)
		var dropPK, addPK []string
		if pkChanged {
			dropPK, addPK = d.primaryKey(name, ft, tt)
		}
		alters = append(alters, dropPK...)
		for _, c := range tt.columns {
			if ft.column(c.name) == nil {
				alters = append(alters, d.addColumn(name, c))
			}
		}
		for _, c := range tt.columns {
			if old := ft.column(c.name); old != nil && !old.same(c) {
				alters = append(alters, d.alterColumn(name, old, c)...)
			}
		}
		for _, c := range ft.columns {
			if tt.column(c.name) == nil {
				alters = append(alters, d.dropColumn(name, c.name))
			}
		}
		alters = append(alters, addPK...)
		for _, ck := range sortedKeys(tt.checks) {
			if ft.checks[ck] != tt.checks[ck] {
				adds = append(adds, d.addConstraint(name, ck, tt.checks[ck]))
			}
		}
		for _, n := range sortedKeys(tt.indexes) {
			if ix, ok := ft.indexes[n]; !ok || !ix.same(tt.indexes[n]) {
				adds = append(adds, d.createIndex(name, tt.indexes[n]))
			}
		}
		for _, fk := range sortedKeys(tt.fks) {
			if ft.fks[fk] != tt.fks[fk] {
				addFKs = append(addFKs, d.addConstraint(name, fk, tt.fks[fk]))
			}
		}
	}
	return slices.Concat(dropFKs, drops, dropTables, typesBefore, creates, alters, typesAfter, adds, addFKs), transactional
}
