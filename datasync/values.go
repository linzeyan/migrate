package datasync

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// normalize turns what a driver returned for a column into the kind's
// canonical Go value: bool, int64, string (decimal, string, time of day,
// JSON, UUID), float64, []byte or time.Time (UTC).
func normalize(k kind, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch k {
	case kindBool:
		return toBool(v)
	case kindInt16, kindInt32, kindInt64:
		n, err := toInt(v)
		if err != nil {
			return nil, err
		}
		lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
		switch k {
		case kindInt16:
			lo, hi = math.MinInt16, math.MaxInt16
		case kindInt32:
			lo, hi = math.MinInt32, math.MaxInt32
		}
		if n < lo || n > hi {
			return nil, fmt.Errorf("%d does not fit in %s", n, k)
		}
		return n, nil
	case kindDecimal:
		return toDecimal(v)
	case kindFloat32, kindFloat64:
		f, err := toFloat(v)
		if err != nil {
			return nil, err
		}
		if k == kindFloat32 {
			f = float64(float32(f))
		}
		return f, nil
	case kindString:
		return toText(v)
	case kindBytes:
		switch x := v.(type) {
		case []byte:
			return append([]byte{}, x...), nil
		case string:
			return []byte(x), nil
		}
	case kindDate:
		t, err := toTime(v, false)
		if err != nil {
			return nil, err
		}
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), nil
	case kindTime:
		return toTimeOfDay(v)
	case kindTimestamp:
		return toTime(v, false)
	case kindTimestampTZ:
		return toTime(v, true)
	case kindJSON:
		s, err := toText(v)
		if err != nil {
			return nil, err
		}
		if !json.Valid([]byte(s)) {
			return nil, fmt.Errorf("invalid JSON %q", abbrev(s))
		}
		return s, nil
	case kindUUID:
		s, err := toText(v)
		if b, ok := v.([]byte); ok && len(b) == 16 {
			s, err = fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
		}
		if err != nil {
			return nil, err
		}
		s = strings.ToLower(strings.TrimSpace(s))
		if !isUUID(s) {
			return nil, fmt.Errorf("invalid UUID %q", s)
		}
		return s, nil
	}
	return nil, fmt.Errorf("cannot read %T as %s", v, k)
}

func abbrev(s string) string {
	if len(s) > 60 {
		return s[:60] + "…"
	}
	return s
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, r := range s {
		switch i {
		case 8, 13, 18, 23:
			if r != '-' {
				return false
			}
		default:
			if !strings.ContainsRune("0123456789abcdef", r) {
				return false
			}
		}
	}
	return true
}

func toBool(v any) (any, error) {
	switch x := v.(type) {
	case bool:
		return x, nil
	case []byte:
		if len(x) == 1 && x[0] <= 1 {
			return x[0] == 1, nil
		}
		return toBool(string(x))
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "1", "t", "true", "y", "yes", "on":
			return true, nil
		case "0", "f", "false", "n", "no", "off":
			return false, nil
		}
		return nil, fmt.Errorf("%q is not a boolean", x)
	}
	n, err := toInt(v)
	if err != nil {
		return nil, err
	}
	return n != 0, nil
}

func toInt(v any) (int64, error) {
	switch x := v.(type) {
	case []byte:
		return strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
	case string:
		return strconv.ParseInt(strings.TrimSpace(x), 10, 64)
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	}
	r := reflect.ValueOf(v)
	switch {
	case r.CanInt():
		return r.Int(), nil
	case r.CanUint():
		if r.Uint() > math.MaxInt64 {
			return 0, fmt.Errorf("%d does not fit in int64", r.Uint())
		}
		return int64(r.Uint()), nil
	case r.CanFloat():
		f := r.Float()
		if f != math.Trunc(f) || f < math.MinInt64 || f >= math.MaxInt64 {
			return 0, fmt.Errorf("%v is not an integer", f)
		}
		return int64(f), nil
	}
	return 0, fmt.Errorf("cannot read %T as an integer", v)
}

func toFloat(v any) (float64, error) {
	switch x := v.(type) {
	case []byte:
		return strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
	case string:
		return strconv.ParseFloat(strings.TrimSpace(x), 64)
	}
	r := reflect.ValueOf(v)
	switch {
	case r.CanFloat():
		return r.Float(), nil
	case r.CanInt():
		return float64(r.Int()), nil
	case r.CanUint():
		return float64(r.Uint()), nil
	}
	return 0, fmt.Errorf("cannot read %T as a float", v)
}

func toDecimal(v any) (any, error) {
	var s string
	switch x := v.(type) {
	case []byte:
		s = string(x)
	case string:
		s = x
	default:
		r := reflect.ValueOf(v)
		switch {
		case r.CanInt():
			s = strconv.FormatInt(r.Int(), 10)
		case r.CanUint():
			s = strconv.FormatUint(r.Uint(), 10)
		case r.CanFloat():
			s = strconv.FormatFloat(r.Float(), 'f', -1, 64)
		default:
			return nil, fmt.Errorf("cannot read %T as a decimal", v)
		}
	}
	s = strings.TrimSpace(s)
	if _, ok := new(big.Rat).SetString(s); !ok {
		return nil, fmt.Errorf("%q is not a decimal", s)
	}
	return s, nil
}

func toText(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case []byte:
		return string(x), nil
	case time.Time:
		return x.Format(time.RFC3339Nano), nil
	case bool:
		return strconv.FormatBool(x), nil
	}
	r := reflect.ValueOf(v)
	switch {
	case r.CanInt():
		return strconv.FormatInt(r.Int(), 10), nil
	case r.CanUint():
		return strconv.FormatUint(r.Uint(), 10), nil
	case r.CanFloat():
		return strconv.FormatFloat(r.Float(), 'g', -1, 64), nil
	}
	return "", fmt.Errorf("cannot read %T as text", v)
}

var timeLayouts = []string{
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999 -07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02T15:04",
	"2006-01-02",
}

func toTime(v any, instant bool) (time.Time, error) {
	var t time.Time
	switch x := v.(type) {
	case time.Time:
		t = x
	case []byte, string:
		s, _ := toText(x)
		s = strings.TrimSpace(s)
		parsed := false
		for _, l := range timeLayouts {
			if p, err := time.Parse(l, s); err == nil {
				t, parsed = p, true
				break
			}
		}
		if !parsed {
			return time.Time{}, fmt.Errorf("%q is not a date or time", s)
		}
	default:
		return time.Time{}, fmt.Errorf("cannot read %T as a time", v)
	}
	if instant {
		return t.UTC(), nil
	}
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC), nil
}

func toTimeOfDay(v any) (any, error) {
	var t time.Time
	switch x := v.(type) {
	case time.Time:
		t = x
	case []byte, string:
		s, _ := toText(x)
		p, err := time.Parse("15:04:05.999999999", strings.TrimSpace(s))
		if err != nil {
			return nil, fmt.Errorf("%q is not a time of day between 00:00:00 and 23:59:59", s)
		}
		t = p
	default:
		return nil, fmt.Errorf("cannot read %T as a time of day", v)
	}
	return t.Format("15:04:05.999999999"), nil
}

// bind turns a canonical value into what family's driver should be given
// for a column of kind k.
func bind(family string, k kind, v any) (any, error) {
	if v == nil {
		if family == "sqlserver" && k == kindBytes {
			return []byte(nil), nil
		}
		return nil, nil
	}
	if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
		switch {
		case family == "postgres":
		case family == "sqlite" && !math.IsNaN(f):
		default:
			return nil, fmt.Errorf("%v cannot be stored in %s", f, family)
		}
	}
	if t, ok := v.(time.Time); ok && family == "mysql" {
		return t.Truncate(time.Microsecond), nil
	}
	if family == "sqlite" {
		switch t := v.(type) {
		case time.Time:
			switch k {
			case kindDate:
				return t.Format("2006-01-02"), nil
			case kindTimestampTZ:
				return t.UTC().Format(time.RFC3339Nano), nil
			}
			return t.Format("2006-01-02 15:04:05.999999999"), nil
		case bool:
			if t {
				return int64(1), nil
			}
			return int64(0), nil
		}
	}
	return v, nil
}

type keyValue struct {
	T string `json:"t"`
	V string `json:"v"`
}

func encodeKey(vals []any) (string, error) {
	out := make([]keyValue, len(vals))
	for i, v := range vals {
		switch x := v.(type) {
		case int64:
			out[i] = keyValue{"i", strconv.FormatInt(x, 10)}
		case uint64:
			out[i] = keyValue{"u", strconv.FormatUint(x, 10)}
		case float64:
			out[i] = keyValue{"f", strconv.FormatFloat(x, 'g', -1, 64)}
		case float32:
			out[i] = keyValue{"f", strconv.FormatFloat(float64(x), 'g', -1, 32)}
		case bool:
			out[i] = keyValue{"b", strconv.FormatBool(x)}
		case string:
			out[i] = keyValue{"s", x}
		case []byte:
			out[i] = keyValue{"x", hex.EncodeToString(x)}
		case time.Time:
			out[i] = keyValue{"t", x.Format(time.RFC3339Nano)}
		default:
			r := reflect.ValueOf(v)
			if r.CanInt() {
				out[i] = keyValue{"i", strconv.FormatInt(r.Int(), 10)}
				continue
			}
			return "", fmt.Errorf("cannot record a key value of type %T", v)
		}
	}
	b, err := json.Marshal(out)
	return string(b), err
}

func decodeKey(s string) ([]any, error) {
	var in []keyValue
	if err := json.Unmarshal([]byte(s), &in); err != nil {
		return nil, err
	}
	out := make([]any, len(in))
	for i, kv := range in {
		var err error
		switch kv.T {
		case "i":
			out[i], err = strconv.ParseInt(kv.V, 10, 64)
		case "u":
			out[i], err = strconv.ParseUint(kv.V, 10, 64)
		case "f":
			out[i], err = strconv.ParseFloat(kv.V, 64)
		case "b":
			out[i], err = strconv.ParseBool(kv.V)
		case "s":
			out[i] = kv.V
		case "x":
			out[i], err = hex.DecodeString(kv.V)
		case "t":
			out[i], err = time.Parse(time.RFC3339Nano, kv.V)
		default:
			err = errors.New("unknown key value type " + kv.T)
		}
		if err != nil {
			return nil, fmt.Errorf("checkpoint key %s: %w", s, err)
		}
	}
	return out, nil
}
