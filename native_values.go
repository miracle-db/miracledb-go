package miracledb

// Values of the native protocol, converted so that a query returns what it
// returns over pgwire: each native value is rewritten to PostgreSQL's text
// form and decoded by pgx's type map for the type's pgwire OID. Parameters:
// integers, floats, booleans, text, bytes and string slices as native CBOR,
// time.Time as RFC 3339 (tag 0), anything else as the text pgx's type map
// encodes, which the server reads like a pgwire text parameter.

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

var nativeOIDs = map[string]uint32{
	"bool": 16, "bytes": 17, "int64": 20, "int16": 21, "int32": 23,
	"string": 25, "email": 25, "phone_e164": 25, "iso_country": 25,
	"currency_amount": 25, "iban": 25,
	"json": 3802, "float32": 700, "float64": 701, "unknown": 705,
	"text_array": 1009, "date": 1082, "timestamp_naive": 1114,
	"timestamp_naive_array": 1115, "timestamp": 1184, "timestamp_array": 1185,
	"interval": 1186, "decimal": 1700, "uuid": 2950,
}

var nativeArrayElements = map[string]string{
	"text_array":            "string",
	"timestamp_array":       "timestamp",
	"timestamp_naive_array": "timestamp_naive",
}

func nativeOID(typeName string) uint32 {
	if oid, ok := nativeOIDs[typeName]; ok {
		return oid
	}
	return 25
}

const microsPerDay = 86_400_000_000

func floorDivMod(a, b int64) (int64, int64) {
	q, r := a/b, a%b
	if r < 0 {
		q--
		r += b
	}
	return q, r
}

// civilDate: proleptic Gregorian date `days` after 1970-01-01, PostgreSQL
// text, and whether it is BC.
func civilDate(days int64) (string, bool) {
	z := days + 719_468
	era := z
	if era < 0 {
		era -= 146_096
	}
	era /= 146_097
	doe := z - era*146_097
	yoe := (doe - doe/1_460 + doe/36_524 - doe/146_096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	day := doy - (153*mp+2)/5 + 1
	month := mp + 3
	if mp >= 10 {
		month = mp - 9
	}
	year := yoe + era*400
	if month <= 2 {
		year++
	}
	bc := year <= 0
	if bc {
		year = 1 - year
	}
	return fmt.Sprintf("%04d-%02d-%02d", year, month, day), bc
}

func timestampText(micros int64, withZone bool) string {
	// With a zone: the instant in the local offset, so pgx parses it in
	// time.Local like its binary decoding over pgwire does.
	if withZone {
		at := time.UnixMicro(micros).In(time.Local)
		if year := at.Year(); year >= 1 && year <= 9999 {
			return at.Format("2006-01-02 15:04:05.999999-07:00:00")
		}
	}
	days, rest := floorDivMod(micros, microsPerDay)
	date, bc := civilDate(days)
	seconds, fraction := rest/1_000_000, rest%1_000_000
	text := fmt.Sprintf("%s %02d:%02d:%02d", date, seconds/3600, seconds/60%60, seconds%60)
	if fraction != 0 {
		text += "." + strings.TrimRight(fmt.Sprintf("%06d", fraction), "0")
	}
	if withZone {
		text += "+00"
	}
	if bc {
		text += " BC"
	}
	return text
}

func floatText(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0 && math.Signbit(f):
		return "-0"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}
	return 0, false
}

// pgText is PostgreSQL's text form of one native value of type typeName.
func pgText(typeName string, v any) string {
	switch typeName {
	case "bool":
		if b, ok := v.(bool); ok {
			if b {
				return "t"
			}
			return "f"
		}
	case "timestamp", "timestamp_naive":
		if n, ok := asInt64(v); ok {
			return timestampText(n, typeName == "timestamp")
		}
	case "date":
		if n, ok := asInt64(v); ok {
			date, bc := civilDate(n)
			if bc {
				return date + " BC"
			}
			return date
		}
	case "uuid":
		if b, ok := v.([]byte); ok && len(b) == 16 {
			h := hex.EncodeToString(b)
			return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
		}
	}
	switch x := v.(type) {
	case []byte:
		return `\x` + hex.EncodeToString(x)
	case float64:
		return floatText(x)
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case string:
		return x
	}
	return fmt.Sprint(v)
}

// arrayLiteral writes a PostgreSQL array literal of element texts.
func arrayLiteral(elementType string, items []any) string {
	var b strings.Builder
	b.WriteByte('{')
	for i, item := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		if item == nil {
			b.WriteString("NULL")
			continue
		}
		text := pgText(elementType, item)
		b.WriteByte('"')
		for _, r := range text {
			if r == '"' || r == '\\' {
				b.WriteByte('\\')
			}
			b.WriteRune(r)
		}
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// nativeText is the PostgreSQL text of one result value (nil for NULL).
func nativeText(typeName string, v any) []byte {
	if v == nil {
		return nil
	}
	if items, ok := v.([]any); ok {
		element := nativeArrayElements[typeName]
		if element == "" {
			element = "string"
		}
		return []byte(arrayLiteral(element, items))
	}
	return []byte(pgText(typeName, v))
}

// decodeNativeValue decodes text with pgx's codec for oid, as rows.Values()
// does over pgwire.
func decodeNativeValue(m *pgtype.Map, oid uint32, text []byte) (any, error) {
	if text == nil {
		return nil, nil
	}
	if typ, ok := m.TypeForOID(oid); ok {
		return typ.Codec.DecodeValue(m, oid, pgtype.TextFormatCode, text)
	}
	return string(text), nil
}

// encodeNativeParam converts one argument for the native wire.
func encodeNativeParam(m *pgtype.Map, v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case bool, string, []byte, int, int8, int16, int32, int64, uint8, uint16, uint32, float32, float64:
		return x, nil
	case uint64:
		if x <= math.MaxInt64 {
			return x, nil
		}
		return strconv.FormatUint(x, 10), nil
	case uint:
		return uint64(x), nil
	case []string:
		return x, nil
	case [16]byte:
		// pgx's UUID form (what the SDK returns for uuid columns).
		h := hex.EncodeToString(x[:])
		return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
	case time.Time:
		return cborTag{Tag: 0, Value: x.Format(time.RFC3339Nano)}, nil
	case driver.Valuer:
		value, err := x.Value()
		if err != nil {
			return nil, err
		}
		if value == nil {
			return nil, nil
		}
		if _, same := value.(driver.Valuer); same {
			return fmt.Sprint(value), nil
		}
		return encodeNativeParam(m, value)
	}
	typ, ok := m.TypeForValue(v)
	if !ok {
		// Maps, structs and other slices: JSON, as pgx encodes them for a
		// json column.
		switch reflect.ValueOf(v).Kind() {
		case reflect.Map, reflect.Struct, reflect.Slice, reflect.Array, reflect.Pointer:
			data, err := json.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("cannot encode parameter of type %T: %w", v, err)
			}
			return string(data), nil
		}
		return nil, fmt.Errorf("cannot encode parameter of type %T", v)
	}
	buf, err := m.Encode(typ.OID, pgtype.TextFormatCode, v, nil)
	if err != nil {
		return nil, err
	}
	if buf == nil {
		return nil, nil
	}
	return string(buf), nil
}
