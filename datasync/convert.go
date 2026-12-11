package datasync

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/encoding/htmlindex"
)

var pgAliases = map[string]string{
	"int": "integer", "int4": "integer", "int2": "smallint", "int8": "bigint", "serial": "integer",
	"bigserial": "bigint", "smallserial": "smallint", "bool": "boolean", "float4": "real",
	"float8": "double precision", "float": "double precision", "varchar": "character varying",
	"char": "character", "bpchar": "character", "decimal": "numeric", "timestamp": "timestamp without time zone",
	"timestamptz": "timestamp with time zone", "time": "time without time zone", "timetz": "time with time zone",
}

// targetColumn reads a type written in the target's own SQL, as given to
// Options.Types, into the column sync will create and convert values to.
func targetColumn(family, typ string) (*column, error) {
	c := &column{native: typ}
	t := parseType(typ)
	var err error
	switch family {
	case "postgres":
		if strings.HasSuffix(t.base, "[]") {
			return nil, fmt.Errorf("type %s: arrays cannot be a conversion target", typ)
		}
		if a, ok := pgAliases[t.base]; ok {
			t.base = a
		}
		probe := &column{native: t.base}
		if len(t.params) > 0 {
			probe.native += "(" + strings.Join(t.params, ",") + ")"
		}
		err = classifyPostgres(probe, "b", "", true)
		*c = *probe
		c.native = typ
		if c.expr != "" {
			return nil, fmt.Errorf("type %s cannot be a conversion target", typ)
		}
	case "mysql":
		err = classifyMySQL(c)
	case "sqlserver":
		length := int64(t.num(0))
		if len(t.params) > 0 && t.params[0] == "max" {
			length = -1
		}
		prec, scale := int64(t.num(0)), int64(t.num(1))
		switch t.base {
		case "char", "nchar", "varchar", "nvarchar", "binary", "varbinary":
			if len(t.params) == 0 {
				length = 1
			}
		case "float":
			prec = 53
			if len(t.params) > 0 {
				prec = int64(t.num(0))
			}
		case "decimal", "numeric":
			if len(t.params) == 0 {
				prec = 18
			}
		}
		err = classifySQLServer(c, t.base, length, prec, scale)
		c.expr = ""
	default:
		err = classifySQLite(c)
	}
	if err != nil {
		return nil, err
	}
	return c, nil
}

var numeric = []kind{kindBool, kindInt16, kindInt32, kindInt64, kindDecimal, kindFloat32, kindFloat64}

// possible says whether any value of kind from can become kind to; when it
// is false only NULL could, and the conversion is refused outright.
func possible(from, to kind) bool {
	if from == to {
		return true
	}
	isNum := slices.Contains(numeric, from)
	switch to {
	case kindString:
		return true
	case kindBytes:
		return from == kindString
	case kindBool, kindInt16, kindInt32, kindInt64, kindDecimal, kindFloat32, kindFloat64:
		return isNum || from == kindString
	case kindDate, kindTimestamp, kindTimestampTZ:
		return from == kindString || from == kindDate || from == kindTimestamp || from == kindTimestampTZ
	case kindTime:
		return from == kindString
	case kindJSON:
		return isNum || from == kindString
	case kindUUID:
		return from == kindString || from == kindBytes
	}
	return false
}

func intRank(k kind) int {
	return map[kind]int{kindBool: 1, kindInt16: 2, kindInt32: 3, kindInt64: 4}[k]
}

func intDigits(k kind) int {
	return map[kind]int{kindBool: 1, kindInt16: 5, kindInt32: 10, kindInt64: 19}[k]
}

// safe says whether every value of src fits dst unchanged, so the source
// need not be scanned first.
func safe(family string, src, dst *column) bool {
	unbounded := dst.size == 0 || family == "sqlite"
	switch {
	case dst.kind == kindString && unbounded:
		return src.kind != kindBytes
	case src.kind == dst.kind && (src.kind == kindString || src.kind == kindBytes):
		return src.size > 0 && src.size <= dst.size
	case intRank(src.kind) > 0 && intRank(dst.kind) > 0:
		return intRank(src.kind) <= intRank(dst.kind)
	case intRank(src.kind) > 0 && dst.kind == kindDecimal:
		return dst.prec == 0 || dst.prec-dst.scale >= intDigits(src.kind)
	case intRank(src.kind) > 0 && dst.kind == kindFloat64:
		return src.kind != kindInt64
	case intRank(src.kind) > 0 && dst.kind == kindFloat32:
		return src.kind == kindBool || src.kind == kindInt16
	case src.kind == kindDecimal && dst.kind == kindDecimal:
		return dst.prec == 0 || src.prec > 0 && src.prec-src.scale <= dst.prec-dst.scale && src.scale <= dst.scale
	case src.kind == kindFloat32 && dst.kind == kindFloat64:
		return true
	case src.kind == kindDate && (dst.kind == kindTimestamp || dst.kind == kindTimestampTZ):
		return true
	case (src.kind == kindTimestamp || src.kind == kindTimestampTZ) && (dst.kind == kindTimestamp || dst.kind == kindTimestampTZ):
		return true
	}
	return src.kind == dst.kind && src.kind != kindDecimal
}

var decimalText = regexp.MustCompile(`^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$`)

func ratOf(s string) (*big.Rat, error) {
	if !decimalText.MatchString(s) {
		return nil, fmt.Errorf("%q is not a number", abbrev(s))
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, fmt.Errorf("%q is not a number", abbrev(s))
	}
	return r, nil
}

func ratText(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	d := new(big.Int).Set(r.Denom())
	digits := 0
	for _, f := range []int64{2, 5} {
		n, rem, fb := 0, new(big.Int), big.NewInt(f)
		for {
			q, m := new(big.Int).QuoRem(d, fb, rem)
			if m.Sign() != 0 {
				break
			}
			d, n = q, n+1
		}
		digits = max(digits, n)
	}
	if d.Cmp(big.NewInt(1)) != 0 {
		digits = 400
	}
	s := r.FloatString(digits)
	return strings.TrimRight(strings.TrimRight(s, "0"), ".")
}

// convert turns a canonical value of kind from into one for column to on
// family, or explains why it cannot without changing the value.
func convert(family string, from kind, v any, to *column) (any, error) {
	if v == nil {
		return nil, nil
	}
	out, err := convertKind(from, v, to.kind)
	if err != nil {
		return nil, err
	}
	return out, fits(family, to, out)
}

func convertKind(from kind, v any, to kind) (any, error) {
	if from == to {
		return v, nil
	}
	switch to {
	case kindString:
		return asText(from, v)
	case kindBytes:
		return []byte(v.(string)), nil
	case kindBool:
		r, err := asRat(from, v)
		if err != nil {
			if s, ok := v.(string); ok {
				return toBool(s)
			}
			return nil, err
		}
		switch r.Cmp(new(big.Rat)) {
		case 0:
			return false, nil
		}
		if r.Cmp(big.NewRat(1, 1)) == 0 {
			return true, nil
		}
		return nil, fmt.Errorf("%s is not 0 or 1", ratText(r))
	case kindInt16, kindInt32, kindInt64:
		r, err := asRat(from, v)
		if err != nil {
			return nil, err
		}
		if !r.IsInt() || !r.Num().IsInt64() {
			return nil, fmt.Errorf("%s is not a whole number that fits in int64", ratText(r))
		}
		return normalize(to, r.Num().Int64())
	case kindDecimal:
		r, err := asRat(from, v)
		if err != nil {
			return nil, err
		}
		return ratText(r), nil
	case kindFloat32, kindFloat64:
		if f, ok := v.(float64); ok {
			if to == kindFloat32 && float64(float32(f)) != f && !math.IsNaN(f) {
				return nil, fmt.Errorf("%v does not fit in a 32-bit float exactly", f)
			}
			return f, nil
		}
		r, err := asRat(from, v)
		if err != nil {
			return nil, err
		}
		bits := 64
		if to == kindFloat32 {
			bits = 32
		}
		f, _ := r.Float64()
		if to == kindFloat32 {
			f = float64(float32(f))
		}
		back, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, bits))
		if !ok || back.Cmp(r) != 0 {
			return nil, fmt.Errorf("%s cannot be stored exactly in a %d-bit float", ratText(r), bits)
		}
		return f, nil
	case kindDate, kindTimestamp, kindTimestampTZ:
		var t time.Time
		if s, ok := v.(string); ok {
			p, err := toTime(s, to == kindTimestampTZ)
			if err != nil {
				return nil, err
			}
			t = p
		} else {
			t = v.(time.Time)
		}
		if to == kindDate {
			if t.Hour() != 0 || t.Minute() != 0 || t.Second() != 0 || t.Nanosecond() != 0 {
				return nil, fmt.Errorf("%s has a time of day a date would drop", t.Format(time.RFC3339Nano))
			}
			return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), nil
		}
		return t.UTC(), nil
	case kindTime:
		return toTimeOfDay(v)
	case kindJSON:
		if s, ok := v.(string); ok && from == kindString {
			if !json.Valid([]byte(s)) {
				return nil, fmt.Errorf("%q is not JSON", abbrev(s))
			}
			return s, nil
		}
		return asText(from, v)
	case kindUUID:
		if b, ok := v.([]byte); ok {
			if len(b) != 16 {
				return nil, fmt.Errorf("%d bytes are not a UUID", len(b))
			}
		}
		return normalize(kindUUID, v)
	}
	return nil, fmt.Errorf("cannot convert %s to %s", from, to)
}

func asRat(from kind, v any) (*big.Rat, error) {
	switch x := v.(type) {
	case bool:
		if x {
			return big.NewRat(1, 1), nil
		}
		return new(big.Rat), nil
	case int64:
		return new(big.Rat).SetInt64(x), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("%v is not a finite number", x)
		}
		bits := 64
		if from == kindFloat32 {
			bits = 32
		}
		return ratOf(strconv.FormatFloat(x, 'g', -1, bits))
	case string:
		return ratOf(x)
	}
	return nil, fmt.Errorf("%s value %v is not a number", from, v)
}

func asText(from kind, v any) (any, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case bool:
		return strconv.FormatBool(x), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		bits := 64
		if from == kindFloat32 {
			bits = 32
		}
		return strconv.FormatFloat(x, 'g', -1, bits), nil
	case []byte:
		if !utf8.Valid(x) {
			return nil, fmt.Errorf("%d bytes are not UTF-8 text", len(x))
		}
		return string(x), nil
	case time.Time:
		switch from {
		case kindDate:
			return x.Format("2006-01-02"), nil
		case kindTimestampTZ:
			return x.Format(time.RFC3339Nano), nil
		}
		return x.Format("2006-01-02 15:04:05.999999999"), nil
	}
	return nil, fmt.Errorf("cannot write %s value %v as text", from, v)
}

// fits checks a converted value against the target column's size,
// precision and range; SQLite enforces no sizes, so only its REAL
// precision is checked.
func fits(family string, c *column, v any) error {
	switch c.kind {
	case kindString:
		s := v.(string)
		if family == "sqlite" {
			return nil
		}
		if c.size == 0 {
			return encodable(c, s)
		}
		n := utf8.RuneCountInString(s)
		if family == "sqlserver" && !strings.Contains(strings.ToLower(c.native), "max") {
			n = len(utf16.Encode([]rune(s)))
		}
		if n > c.size {
			return fmt.Errorf("%q is %d characters, more than %s holds", abbrev(s), n, c.native)
		}
		return encodable(c, s)
	case kindBytes:
		if b := v.([]byte); c.size > 0 && family != "sqlite" && len(b) > c.size {
			return fmt.Errorf("%d bytes are more than %s holds", len(b), c.native)
		}
	case kindDecimal:
		r, err := ratOf(v.(string))
		if err != nil {
			return err
		}
		text := ratText(r)
		intPart, frac, _ := strings.Cut(strings.TrimLeft(text, "-"), ".")
		intPart = strings.TrimLeft(intPart, "0")
		if family == "sqlite" {
			digits := len(strings.TrimLeft(intPart+frac, "0"))
			if digits > sqliteExactDigits && !strings.Contains(strings.ToUpper(c.native), "TEXT") {
				return fmt.Errorf("%s has %d digits; a SQLite %s keeps 15 (declare it DECIMAL TEXT(p,s))", text, digits, c.native)
			}
			return nil
		}
		if c.prec == 0 {
			return nil
		}
		if len(frac) > c.scale {
			return fmt.Errorf("%s has more than %d decimal places for %s", text, c.scale, c.native)
		}
		if len(intPart) > c.prec-c.scale {
			return fmt.Errorf("%s has more than %d integer digits for %s", text, c.prec-c.scale, c.native)
		}
	}
	return nil
}

var codePages = map[int]string{874: "windows-874", 932: "shift_jis", 936: "gbk", 949: "euc-kr", 950: "big5"}

// encodable checks that s survives a SQL Server column stored in a
// single- or double-byte code page, which turns other characters into "?".
func encodable(c *column, s string) error {
	if c.codePage == 0 || c.codePage == 65001 {
		return nil
	}
	name, ok := codePages[c.codePage]
	if !ok {
		name = fmt.Sprintf("windows-%d", c.codePage)
	}
	enc, err := htmlindex.Get(name)
	if err != nil {
		return nil
	}
	if _, err := enc.NewEncoder().String(s); err != nil {
		return fmt.Errorf("%q has characters the %s column's code page %d cannot store", abbrev(s), c.native, c.codePage)
	}
	return nil
}

// typedColumns are the columns a key of Options.Types names, nil when a
// table it names lacks the column.
func typedColumns(tables []*table, spec string) []*column {
	named, cn, _ := ruleTables(tables, spec)
	var cols []*column
	for _, t := range named {
		c := t.col(cn)
		if c == nil {
			return nil
		}
		cols = append(cols, c)
	}
	return cols
}

// applyTypes gives the columns named in types ("table.column": target
// type) the target type they are to be created with and converted to.
func applyTypes(family string, tables []*table, types map[string]string) []string {
	var problems []string
	for _, spec := range ruleKeys(tables, types) {
		typ := types[spec]
		cols := typedColumns(tables, spec)
		if cols == nil {
			problems = append(problems, fmt.Sprintf("--type %s: no such table.column among the tables being copied", spec))
			continue
		}
		for _, col := range cols {
			dst, err := targetColumn(family, typ)
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", spec, err))
				break
			}
			if !possible(col.kind, dst.kind) {
				problems = append(problems, fmt.Sprintf("%s: a %s (%s) value can never become %s", spec, col.kind, col.native, typ))
				break
			}
			col.dst = dst
		}
	}
	slices.Sort(problems)
	return problems
}

// checkConversions reads every value of the converted columns that are not
// safe and lists the first few that would not survive the conversion.
func checkConversions(ctx context.Context, src *endpoint, family string, tables []*table) ([]string, error) {
	var problems []string
	for _, t := range tables {
		for _, c := range t.cols {
			if c.dst == nil || safe(family, c, c.dst) {
				continue
			}
			probe := &table{schema: t.schema, name: t.name, cols: append(slices.Clone(t.key), c), key: t.key, where: t.where}
			stmt, err := src.conn.PrepareContext(ctx, pageQuery(src.family, probe, true, math.MaxInt32))
			if err != nil {
				return nil, err
			}
			rows, err := stmt.QueryContext(ctx)
			if err != nil {
				_ = stmt.Close()
				return nil, err
			}
			raw := make([]any, len(probe.cols))
			ptrs := make([]any, len(raw))
			for i := range raw {
				ptrs[i] = &raw[i]
			}
			bad := 0
			for rows.Next() && bad < 5 {
				if err := rows.Scan(ptrs...); err != nil {
					rows.Close()
					_ = stmt.Close()
					return nil, err
				}
				v, err := normalize(c.kind, raw[len(raw)-1])
				if err == nil {
					_, err = convert(family, c.kind, v, c.dst)
				}
				if err != nil {
					bad++
					key := make([]string, len(t.key))
					for i, k := range t.key {
						kv := raw[i]
						if b, ok := kv.([]byte); ok {
							kv = string(b)
						}
						key[i] = fmt.Sprintf("%s=%v", k.name, kv)
					}
					problems = append(problems, fmt.Sprintf("%s.%s to %s, row %s: %v", t.id(), c.name, c.dst.native, strings.Join(key, ","), err))
				}
			}
			err = closeRows(rows)
			_ = stmt.Close()
			if err != nil {
				return nil, err
			}
		}
	}
	return problems, nil
}
