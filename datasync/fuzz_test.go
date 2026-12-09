package datasync

import (
	"bytes"
	"context"
	"database/sql"
	"math"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
)

// FuzzCheckpointKeyRoundTrip: a key saved in a checkpoint must come back
// as the same values, or a resumed copy would skip or repeat rows.
func FuzzCheckpointKeyRoundTrip(f *testing.F) {
	f.Add(int64(-1), uint64(math.MaxUint64), 1.5, "a\"b\\c", []byte{0, 255}, int64(0), true)
	f.Add(int64(math.MinInt64), uint64(0), math.Copysign(0, -1), "", []byte{}, int64(-62135596800000000), false)
	f.Fuzz(func(t *testing.T, i int64, u uint64, fl float64, s string, b []byte, nanos int64, bo bool) {
		if math.IsNaN(fl) || math.IsInf(fl, 0) || !utf8.ValidString(s) {
			return
		}
		tm := time.Unix(0, nanos).UTC()
		in := []any{i, u, fl, s, b, tm, bo}
		enc, err := encodeKey(in)
		if err != nil {
			t.Fatal(err)
		}
		out, err := decodeKey(enc)
		if err != nil {
			t.Fatalf("%s: %v", enc, err)
		}
		if out[0] != i || out[1] != u || out[2] != fl || out[3] != s || !bytes.Equal(out[4].([]byte), b) ||
			!out[5].(time.Time).Equal(tm) || out[6] != bo {
			t.Fatalf("%v came back as %v", in, out)
		}
	})
}

// FuzzSQLiteQuoteRoundTrip runs SQLite's own quote() on a key and parses
// the result back, as the trigger log does.
func FuzzSQLiteQuoteRoundTrip(f *testing.F) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		f.Fatal(err)
	}
	defer db.Close()
	f.Add(int64(42), 3.25, "it's, a ' test", []byte("x'y"))
	f.Add(int64(math.MinInt64), 1e300, "", []byte{})
	f.Add(int64(0), -0.1, "é,'', X'00'", []byte{0, 1, 2})
	f.Fuzz(func(t *testing.T, n int64, fl float64, s string, b []byte) {
		if math.IsNaN(fl) || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return
		}
		var q string
		if err := db.QueryRowContext(context.Background(), `SELECT quote(?) || ',' || quote(?) || ',' || quote(?) || ',' || quote(?)`, n, fl, s, b).Scan(&q); err != nil {
			t.Fatal(err)
		}
		got, err := parseQuoted(q)
		if err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		if len(got) != 4 || got[0] != n || got[2] != s {
			t.Fatalf("%q parsed as %#v", q, got)
		}
		if x, ok := got[1].(float64); !ok || (x != fl && !(math.IsInf(fl, 0) && math.IsInf(x, 0))) {
			if i, isInt := got[1].(int64); !isInt || float64(i) != fl {
				t.Fatalf("real %v quoted as %q came back as %#v", fl, q, got[1])
			}
		}
		if g, ok := got[3].([]byte); !ok || !bytes.Equal(g, b) {
			t.Fatalf("blob %x quoted as %q came back as %#v", b, q, got[3])
		}
	})
}

// FuzzDecimalTextRoundTrip: a decimal written out by ratText must read
// back as the same number.
func FuzzDecimalTextRoundTrip(f *testing.F) {
	for _, s := range []string{"0", "-1.50", ".5", "1e-30", "123456789012345678901234567890.0000000001", "+7E+3"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > 200 {
			return
		}
		r, err := ratOf(s)
		if err != nil {
			return
		}
		if r.Denom().BitLen()+r.Num().BitLen() > 20000 {
			return
		}
		back, err := ratOf(ratText(r))
		if err != nil || back.Cmp(r) != 0 {
			t.Fatalf("%q -> %q -> %v (%v)", s, ratText(r), back, err)
		}
	})
}

// FuzzNameStyles: --names convention must give the same name however
// often it is applied, so a second run finds the tables the first made.
// PascalCase cannot keep apart one-letter words ("a_b" and "AB" both
// become "AB", then "Ab") or words next to letters without case (digits,
// CJK), so the PascalCase check takes ASCII names without those.
func FuzzNameStyles(f *testing.F) {
	for _, s := range []string{"UserAccounts", "user_accounts", "HTTPServerID", "ÉtéCafé", "a1B2", "__x__", "日本語"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if !utf8.ValidString(s) {
			return
		}
		sn := snakeCase(s)
		if again := snakeCase(sn); again != sn {
			t.Fatalf("snakeCase(%q) = %q, but snakeCase(%q) = %q", s, sn, sn, again)
		}
		for _, r := range s {
			if r > unicode.MaxASCII {
				return
			}
		}
		for _, w := range words(s) {
			if len(w) == 1 || w[0] >= '0' && w[0] <= '9' {
				return
			}
		}
		pc := pascalCase(s)
		if again := pascalCase(pc); again != pc {
			t.Fatalf("pascalCase(%q) = %q, but pascalCase(%q) = %q", s, pc, pc, again)
		}
	})
}

// FuzzChangeLogText: positions read back from a checkpoint and SQL text
// read from the binary log come from outside; parsing them must not panic,
// and a position must survive a round trip.
func FuzzChangeLogText(f *testing.F) {
	f.Add("mysql-bin.000012:91822", "TRUNCATE TABLE `shop`.`orders`")
	f.Add("migrate_sync_0123456789abcdef@16/B374D848", "DROP TABLE IF EXISTS a, `b`")
	f.Add("abc:12", "RENAME TABLE a TO b, c TO d")
	f.Fuzz(func(t *testing.T, pos, q string) {
		if p, err := parseBinlogPos(pos); err == nil {
			if again, err := parseBinlogPos(p.String()); err != nil || again != p {
				t.Fatalf("%q -> %q -> %v %v", pos, p.String(), again, err)
			}
		}
		_, _, _ = parsePGPos(pos)
		_, _, _ = parseSQLitePos(pos)
		_, _, _ = parseTruncate(q)
		_ = replacesTable(q, "shop", "shop", "orders")
	})
}
