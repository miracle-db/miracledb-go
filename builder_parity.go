package miracledb

// Builder additions of docs/guide/sdk-builder-schema-parity.md: JSON path
// filters (section 3), the typed EXPLAIN estimate (section 1) and field
// history (section 5).

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

var (
	errInvalidJSONPath     = &Error{Message: "miracledb: JSON path must be field.segment[.segment...] with segments matching [A-Za-z0-9_-]+"}
	errInvalidJSONOperator = &Error{Message: "miracledb: JSON path filter operator must be = or !="}
	errInvalidJSONValue    = &Error{Message: "miracledb: JSON path filter value must be a string, an integer, a boolean or a finite float"}
)

// WhereJSON adds ("field" #>> ARRAY['seg',...]::text[]) = $n, joined with AND.
// path is "field.segment[.segment...]": field follows the builder identifier
// rule and each segment matches [A-Za-z0-9_-]+. The nested value is read as
// text, so value is bound as text: a string as is, an integer in decimal, a
// boolean as true/false, a finite float in its shortest JSON form keeping a
// trailing ".0". nil, slices, maps, NaN and infinities are refused.
func (b Builder) WhereJSON(path string, value any) Builder {
	return b.whereJSON(path, "=", value, "AND")
}

// WhereJSONOp is WhereJSON with operator "=" or "!=".
func (b Builder) WhereJSONOp(path, operator string, value any) Builder {
	return b.whereJSON(path, operator, value, "AND")
}

// OrWhereJSON is WhereJSON joined with OR. SQL AND precedence applies.
func (b Builder) OrWhereJSON(path string, value any) Builder {
	return b.whereJSON(path, "=", value, "OR")
}

// OrWhereJSONOp is WhereJSONOp joined with OR.
func (b Builder) OrWhereJSONOp(path, operator string, value any) Builder {
	return b.whereJSON(path, operator, value, "OR")
}

func (b Builder) whereJSON(path, operator string, value any, connector string) Builder {
	if b.err != nil {
		return b.clone()
	}
	field, segments, err := parseJSONPath(path)
	if err != nil {
		return b.fail(err)
	}
	op := strings.TrimSpace(operator)
	if op != "=" && op != "!=" {
		return b.fail(errInvalidJSONOperator)
	}
	text, err := jsonFilterText(value)
	if err != nil {
		return b.fail(err)
	}
	b = b.clone()
	b.predicates = append(b.predicates, builderPredicate{
		connector: connector, column: field, op: op, value: text, jsonPath: segments,
	})
	return b
}

func parseJSONPath(path string) (string, []string, error) {
	parts := strings.Split(path, ".")
	if len(parts) < 2 {
		return "", nil, errInvalidJSONPath
	}
	if !validBuilderIdentifier(parts[0]) {
		return "", nil, errInvalidBuilderIdentifier
	}
	for _, segment := range parts[1:] {
		if segment == "" {
			return "", nil, errInvalidJSONPath
		}
		for i := 0; i < len(segment); i++ {
			c := segment[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
				return "", nil, errInvalidJSONPath
			}
		}
	}
	return parts[0], append([]string(nil), parts[1:]...), nil
}

func jsonFilterText(value any) (string, error) {
	if isNilBuilderValue(value) {
		return "", errInvalidJSONValue
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.String:
		return v.String(), nil
	case reflect.Bool:
		return strconv.FormatBool(v.Bool()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(v.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", errInvalidJSONValue
		}
		var encoded []byte
		var err error
		if v.Kind() == reflect.Float32 {
			encoded, err = json.Marshal(float32(f))
		} else {
			encoded, err = json.Marshal(f)
		}
		if err != nil {
			return "", errInvalidJSONValue
		}
		text := string(encoded)
		if !strings.ContainsAny(text, ".eE") {
			text += ".0"
		}
		return text, nil
	}
	return "", errInvalidJSONValue
}

// PlanAccessPath is one access_path row of an EXPLAIN, with the index_state
// row that followed it when the server sent one.
type PlanAccessPath struct {
	Path       string
	IndexState string
}

// PlanMetric is one metric/value row of an EXPLAIN, as received.
type PlanMetric struct {
	Metric string
	Value  string
}

// EstimatedPlan is the typed EXPLAIN estimate of a SELECT. Missing integers
// read as 0, RowsReturned is nil when the server says "unknown", sends a
// negative value or omits it, a non-finite CloudCostUSD reads as 0,
// and Confidence is "unknown" when absent. Raw keeps every row in order,
// including repeated and unknown metrics.
type EstimatedPlan struct {
	PlanKind     string
	RowsScanned  int64
	RowsReturned *int64
	BytesRead    int64
	DurationMs   int64
	CloudCostUSD float64
	Confidence   string
	AccessPaths  []PlanAccessPath
	Raw          []PlanMetric
}

// Estimate runs EXPLAIN on the exact SELECT and parameters Get would send and
// returns the typed estimate. The SELECT itself is not executed. Plan keeps
// returning the raw rows.
func (b Builder) Estimate(ctx context.Context) (*EstimatedPlan, error) {
	result, err := b.Plan(ctx)
	if err != nil {
		return nil, err
	}
	return parseEstimatedPlan(result.Rows), nil
}

func planText(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

func parseEstimatedPlan(rows []map[string]any) *EstimatedPlan {
	plan := &EstimatedPlan{Confidence: "unknown", AccessPaths: []PlanAccessPath{}, Raw: make([]PlanMetric, 0, len(rows))}
	integer := func(text string) int64 {
		n, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		if err != nil {
			return 0
		}
		return n
	}
	lastPath := -1
	for _, row := range rows {
		metric := planText(row["metric"])
		value := planText(row["value"])
		plan.Raw = append(plan.Raw, PlanMetric{Metric: metric, Value: value})
		switch metric {
		case "plan_kind":
			plan.PlanKind = value
		case "access_path":
			plan.AccessPaths = append(plan.AccessPaths, PlanAccessPath{Path: value})
			lastPath = len(plan.AccessPaths) - 1
		case "index_state":
			if lastPath >= 0 && plan.AccessPaths[lastPath].IndexState == "" {
				plan.AccessPaths[lastPath].IndexState = value
			}
		case "rows_scanned":
			plan.RowsScanned = integer(value)
		case "rows_returned":
			if n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && n >= 0 {
				plan.RowsReturned = &n
			} else {
				plan.RowsReturned = nil
			}
		case "bytes_read":
			plan.BytesRead = integer(value)
		case "duration_ms":
			plan.DurationMs = integer(value)
		case "cloud_cost_usd":
			if f, err := strconv.ParseFloat(strings.TrimSpace(value), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				plan.CloudCostUSD = f
			} else {
				plan.CloudCostUSD = 0
			}
		case "confidence":
			plan.Confidence = value
		}
	}
	return plan
}

var historyEpoch = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)

// FieldHistory returns every version of field for the rows matching the
// builder's predicates, with FOR SYSTEM_TIME BETWEEN from AND to (inclusive).
// It projects the primary key and field (only the key when field is the
// key). The builder's projection, distinct, aggregates, grouping, ordering,
// limit, offset and AsOf/History are not applied, so the history is not
// truncated by accident.
//
// A nil from means 1970-01-01T00:00:00Z and a nil to means now (UTC). The
// rows come in server order, which is not a guaranteed chronological order,
// and carry no version timestamp. When a max_temporal_window_ms limit is
// active (SetMaxTemporalWindow or server-wide), the default window since 1970
// is refused with SQLSTATE 54000: pass from and to.
func (b Builder) FieldHistory(ctx context.Context, field string, from, to *time.Time) (*QueryResult, error) {
	if err := b.terminalError(ctx); err != nil {
		return nil, err
	}
	if !validBuilderIdentifier(field) {
		return nil, errInvalidBuilderIdentifier
	}
	start := historyEpoch
	if from != nil {
		start = *from
	}
	end := time.Now().UTC()
	if to != nil {
		end = *to
	}
	startText, err := builderTimestamp(start)
	if err != nil {
		return nil, err
	}
	endText, err := builderTimestamp(end)
	if err != nil {
		return nil, err
	}
	if start.UTC().After(end.UTC()) {
		return nil, errInvalidHistoryRange
	}
	projection := quoteBuilderIdentifier(b.primaryKey)
	if field != b.primaryKey {
		projection += ", " + quoteBuilderIdentifier(field)
	}
	sql := "SELECT " + projection + " FROM " + quoteBuilderIdentifier(b.entity) +
		" FOR SYSTEM_TIME BETWEEN '" + startText + "' AND '" + endText + "'"
	whereSQL, args := b.whereSQL(0)
	return b.execute(ctx, sql+whereSQL, args)
}
