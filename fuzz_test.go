package migrate

import (
	"strings"
	"testing"
)

var fuzzDialects = []Dialect{Postgres, MySQL, SQLite, SQLServer, CockroachDB, TiDB}

// FuzzParseAndLint feeds arbitrary files to Parse and Lint: neither may
// panic, Parse must never return an empty statement, and codeOf must keep
// every byte offset and line break of the statement, or the lines Lint
// reports would point at the wrong place.
func FuzzParseAndLint(f *testing.F) {
	for _, s := range []string{
		"-- +migrate Up\nCREATE TABLE a (id INT);\n-- +migrate Down\nDROP TABLE a;\n",
		"-- +migrate Up\n-- +migrate StatementBegin\nCREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql;\n-- +migrate StatementEnd\n",
		"-- +migrate Up\n-- +migrate NoTransaction\nCREATE INDEX CONCURRENTLY i ON t (a);\n",
		"-- +migrate Up\nINSERT INTO t VALUES ('a;b', \"c;d\", `e;f`); /* ; */ -- ;\nSELECT $tag$ ; $tag$;\n",
		"-- +migrate Up\nCREATE TABLE [a(b] (id INT)\nGO\nSELECT 1\n",
		"-- +migrate Up\nSELECT 'it\\'s';\n# comment (\n",
		"\ufeff-- +migrate Up\r\nSELECT 1;\r\n",
		"-- +migrate Up\nSELECT (1;\nCOMMIT;\nVACUUM;\nDELIMITER //\n\\c db\n:setvar x 1\n",
	} {
		for i := range fuzzDialects {
			f.Add(s, uint8(i))
		}
	}
	f.Fuzz(func(t *testing.T, content string, which uint8) {
		d := fuzzDialects[int(which)%len(fuzzDialects)]
		m, err := Parse(content, d)
		if err != nil {
			return
		}
		m.Source = "x.sql"
		secs := []*Section{&m.Up}
		if m.Down != nil {
			secs = append(secs, m.Down)
		}
		for _, sec := range secs {
			for _, st := range sec.Statements {
				if strings.TrimSpace(st) == "" {
					t.Fatalf("empty statement from %q", content)
				}
				code, _ := codeOf(st, d.Family())
				if len(code) != len(st) || strings.Count(code, "\n") != strings.Count(st, "\n") {
					t.Fatalf("codeOf moved text: %q -> %q", st, code)
				}
			}
		}
		for _, p := range Lint(m, d) {
			if p.Message == "" || p.Source != "x.sql" || (p.Severity != SeverityError && p.Severity != SeverityWarning) {
				t.Fatalf("malformed problem %+v", p)
			}
		}
	})
}
