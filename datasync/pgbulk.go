package datasync

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// pgBulkRows is the page size from which PostgreSQL pages are copied into
// a staging table and upserted from there.
const pgBulkRows = 300

// errNoBulk says a page holds a value pgText cannot write, so it goes the
// way upsertSQL does instead.
var errNoBulk = errors.New("no bulk copy")

// pgText is v, a bound value of kind k, in PostgreSQL's input syntax.
func pgText(k kind, v any) (any, bool) {
	switch x := v.(type) {
	case nil:
		return nil, true
	case string:
		return x, true
	case int64:
		return strconv.FormatInt(x, 10), true
	case float64:
		switch {
		case math.IsNaN(x):
			return "NaN", true
		case math.IsInf(x, 1):
			return "Infinity", true
		case math.IsInf(x, -1):
			return "-Infinity", true
		}
		bits := 64
		if k == kindFloat32 {
			bits = 32
		}
		return strconv.FormatFloat(x, 'g', -1, bits), true
	case bool:
		return strconv.FormatBool(x), true
	case []byte:
		return `\x` + hex.EncodeToString(x), true
	case time.Time:
		if x.Year() < 1 || x.Year() > 9999 {
			return nil, false
		}
		x = x.Truncate(time.Microsecond)
		switch k {
		case kindDate:
			return x.Format("2006-01-02"), true
		case kindTimestamp:
			return x.Format("2006-01-02 15:04:05.999999"), true
		case kindTimestampTZ:
			return x.UTC().Format("2006-01-02 15:04:05.999999Z07:00"), true
		}
	}
	return nil, false
}

func (w *writer) pgStage() string {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s\x00%d", w.t.id(), len(w.t.cols))
	return fmt.Sprintf("migrate_stage_%x", h.Sum64())
}

// pgBulkUpsert writes the bound rows in args the way upsertSQL does, but
// copies them into a staging table of text columns over conn, the
// connection of tx, and casts them from there.
func (w *writer) pgBulkUpsert(ctx context.Context, conn *sql.Conn, tx *sql.Tx, args []any) error {
	per := len(w.t.cols)
	rows := make([][]any, 0, len(args)/per)
	for at := 0; at < len(args); at += per {
		row := make([]any, per)
		for i := range per {
			k := w.t.cols[i].kind
			if c := w.t.cols[i]; c.dst != nil {
				k = c.dst.kind
			}
			var ok bool
			if row[i], ok = pgText(k, args[at+i]); !ok {
				return errNoBulk
			}
		}
		rows = append(rows, row)
	}
	name := w.pgStage()
	cols := make([]string, per)
	defs := make([]string, per)
	for i := range per {
		cols[i] = fmt.Sprintf("v%d", i+1)
		defs[i] = cols[i] + " text"
	}
	if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE IF NOT EXISTS "+name+" ("+strings.Join(defs, ", ")+") ON COMMIT DELETE ROWS"); err != nil {
		return fmt.Errorf("staging table: %w", err)
	}
	err := conn.Raw(func(dc any) error {
		_, err := dc.(*stdlib.Conn).Conn().CopyFrom(ctx, pgx.Identifier{name}, cols, pgx.CopyFromRows(rows))
		return err
	})
	if err != nil {
		return fmt.Errorf("copy: %w", err)
	}
	if w.pgMerge == "" {
		w.pgMerge = pgStageSQL(w.t, w.types, name)
	}
	_, err = tx.ExecContext(ctx, w.pgMerge)
	return err
}
