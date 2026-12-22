package miracledb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// recordingExecer records Query and Exec calls (both count as SQL sent).
type recordingExecer struct {
	calls  int
	sql    []string
	args   [][]any
	result *QueryResult
}

func (r *recordingExecer) Query(_ context.Context, sql string, args ...any) (*QueryResult, error) {
	r.calls++
	r.sql = append(r.sql, sql)
	r.args = append(r.args, append([]any(nil), args...))
	if r.result == nil {
		return &QueryResult{}, nil
	}
	return r.result, nil
}

func (r *recordingExecer) Exec(ctx context.Context, sql string, args ...any) (*QueryResult, error) {
	return r.Query(ctx, sql, args...)
}

func (r *recordingExecer) last() string {
	if len(r.sql) == 0 {
		return ""
	}
	return r.sql[len(r.sql)-1]
}

func planRows(pairs ...string) []map[string]any {
	rows := make([]map[string]any, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		rows = append(rows, map[string]any{"metric": pairs[i], "value": pairs[i+1]})
	}
	return rows
}

func TestEstimatedPlanParsesFullPlan(t *testing.T) {
	plan := parseEstimatedPlan(planRows(
		"plan_kind", "project",
		"access_path", "Index Scan using a_idx on a (tag = <literal>)",
		"index_state", "built",
		"access_path", "Seq Scan on b",
		"rows_scanned", "12",
		"rows_returned", "3",
		"bytes_read", "4096",
		"duration_ms", "7",
		"cloud_cost_usd", "0.000125",
		"confidence", "high",
		"future_metric", "x",
	))
	if plan.PlanKind != "project" || plan.RowsScanned != 12 || plan.RowsReturned == nil || *plan.RowsReturned != 3 ||
		plan.BytesRead != 4096 || plan.DurationMs != 7 || plan.CloudCostUSD != 0.000125 || plan.Confidence != "high" {
		t.Fatalf("plan = %+v", plan)
	}
	want := []PlanAccessPath{{Path: "Index Scan using a_idx on a (tag = <literal>)", IndexState: "built"}, {Path: "Seq Scan on b"}}
	if !reflect.DeepEqual(plan.AccessPaths, want) {
		t.Fatalf("access paths = %#v", plan.AccessPaths)
	}
	if len(plan.Raw) != 11 || plan.Raw[10] != (PlanMetric{"future_metric", "x"}) || plan.Raw[3] != (PlanMetric{"access_path", "Seq Scan on b"}) {
		t.Fatalf("raw = %#v", plan.Raw)
	}
}

func TestEstimatedPlanToleratesMissingAndUnknown(t *testing.T) {
	plan := parseEstimatedPlan(planRows(
		"access_path", "Seq Scan on a",
		"access_path", "Seq Scan on a",
		"rows_scanned", "not-a-number",
	))
	if plan.RowsReturned != nil || plan.RowsScanned != 0 || plan.BytesRead != 0 || plan.DurationMs != 0 ||
		plan.Confidence != "unknown" || plan.PlanKind != "" || len(plan.AccessPaths) != 2 || len(plan.Raw) != 3 {
		t.Fatalf("plan = %+v", plan)
	}
	unknown := parseEstimatedPlan(planRows("rows_returned", "unknown", "index_state", "orphan"))
	if unknown.RowsReturned != nil || len(unknown.AccessPaths) != 0 || len(unknown.Raw) != 2 {
		t.Fatalf("unknown = %+v", unknown)
	}
	empty := parseEstimatedPlan(nil)
	if empty.Confidence != "unknown" || empty.AccessPaths == nil || empty.Raw == nil {
		t.Fatalf("empty = %+v", empty)
	}
}

func TestEstimateSendsExplainOfGet(t *testing.T) {
	r := &recordingExecer{result: &QueryResult{Rows: planRows("plan_kind", "project", "rows_scanned", "5")}}
	b := newBuilder(r, "items").Where("tag", "x").OrderByNulls("val", "asc", "first").Limit(3)
	if _, err := b.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	plan, err := b.Estimate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if r.sql[1] != "EXPLAIN "+r.sql[0] || !reflect.DeepEqual(r.args[1], r.args[0]) {
		t.Fatalf("estimate sent %q %v, get sent %q %v", r.sql[1], r.args[1], r.sql[0], r.args[0])
	}
	if plan.PlanKind != "project" || plan.RowsScanned != 5 {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestGuardLimitParsing(t *testing.T) {
	for input, want := range map[string]int64{
		"0": 0, "250": 250, " 250 ms ": 250, "2s": 2000, "2 SEC": 2000, "3 secs": 3000, "1second": 1000,
		"4 seconds": 4000, "1m": 60_000, "1 Min": 60_000, "2 mins": 120_000, "1 minute": 60_000, "2minutes": 120_000,
		"1h": 3_600_000, "1 hr": 3_600_000, "1 hour": 3_600_000, "2 HOURS": 7_200_000,
	} {
		got, err := parseGuardDuration(input)
		if err != nil || got != want {
			t.Errorf("duration %q = %d, %v; want %d", input, got, err, want)
		}
	}
	for input, want := range map[string]int64{
		"0": 0, "512": 512, "1 b": 1, "2 byte": 2, "3 bytes": 3, "1 KB": 1024, "1kib": 1024, "2 MB": 2 << 20,
		"1 mib": 1 << 20, "1 gb": 1 << 30, "1 GiB": 1 << 30, "1 tb": 1 << 40, "1 tib": 1 << 40,
	} {
		got, err := parseGuardBytes(input)
		if err != nil || got != want {
			t.Errorf("bytes %q = %d, %v; want %d", input, got, err, want)
		}
	}
	for _, input := range []string{"", " ", "-1", "+1", "10 parsecs", "1.5s", "1,5s", "s", "1 s s", "1e3", "1 kb"} {
		if input == "1 kb" {
			continue // valid for bytes only
		}
		if _, err := parseGuardDuration(input); err == nil {
			t.Errorf("duration %q accepted", input)
		}
	}
	for _, input := range []string{"", "-1", "10 parsecs", "1.5kb", "1 ms", "1 pb"} {
		if _, err := parseGuardBytes(input); err == nil {
			t.Errorf("bytes %q accepted", input)
		}
	}
	for _, input := range []string{"9223372036854775808", "9223372036854775807 ms0", "3000000000000000 h", "99999999999999999999"} {
		if _, err := parseGuardDuration(input); err == nil {
			t.Errorf("overflow %q accepted", input)
		}
	}
	if _, err := parseGuardBytes("9000000 tb"); !errors.Is(err, errGuardOverflow) {
		t.Errorf("byte overflow: %v", err)
	}
	if got, err := parseGuardDuration("9223372036854775807"); err != nil || got != math.MaxInt64 {
		t.Errorf("max = %d %v", got, err)
	}
	if got, err := guardDurationMillis(1500 * time.Millisecond); err != nil || got != 1500 {
		t.Errorf("duration value = %d %v", got, err)
	}
	for _, d := range []time.Duration{-time.Millisecond, 1500 * time.Microsecond} {
		if _, err := guardDurationMillis(d); err == nil {
			t.Errorf("duration %v accepted", d)
		}
	}
}

func TestGuardSettersSQL(t *testing.T) {
	ctx := context.Background()
	r := &recordingExecer{}
	steps := []struct {
		run  func() error
		want string
	}{
		{func() error {
			return setGuardString(ctx, r, false, guardMaxQueryCost, "2s", parseGuardDuration)
		}, "SET miracle.max_query_cost_ms = 2000"},
		{func() error {
			return setGuardString(ctx, r, false, guardMaxBytesRead, "1 KB", parseGuardBytes)
		}, "SET miracle.max_bytes_read = 1024"},
		{func() error {
			return setGuardString(ctx, r, true, guardMaxTemporalWindow, "1s", parseGuardDuration)
		}, "SET LOCAL miracle.max_temporal_window_ms = 1000"},
		{func() error {
			return setGuardDuration(ctx, r, true, guardStatementTimeout, 3*time.Second)
		}, "SET LOCAL statement_timeout = 3000"},
		{func() error { return resetGuard(ctx, r, guardMaxBytesRead) }, "RESET miracle.max_bytes_read"},
	}
	for i, step := range steps {
		if err := step.run(); err != nil || r.calls != i+1 || r.last() != step.want {
			t.Fatalf("step %d: %v %q (calls %d), want %q", i, err, r.last(), r.calls, step.want)
		}
	}
	before := r.calls
	for _, input := range []string{"-1", "10 parsecs", "1.5s", "99999999999999999999"} {
		if err := setGuardString(ctx, r, false, guardMaxQueryCost, input, parseGuardDuration); err == nil {
			t.Fatalf("%q accepted", input)
		}
	}
	if err := setGuardDuration(ctx, r, false, guardMaxQueryCost, -time.Second); err == nil {
		t.Fatal("negative duration accepted")
	}
	if r.calls != before {
		t.Fatalf("invalid guard input sent SQL: %v", r.sql[before:])
	}
	// A closed client refuses invalid input with the validation error, not
	// a connection error.
	var c Client
	if err := c.SetMaxQueryCost(ctx, "1.5s"); err != errInvalidGuardDuration {
		t.Fatalf("client invalid = %v", err)
	}
	if err := c.SetMaxBytesRead(ctx, "-1"); err != errInvalidGuardBytes {
		t.Fatalf("client invalid bytes = %v", err)
	}
}

func TestWhereJSONSQL(t *testing.T) {
	r := &recordingExecer{}
	b := newBuilder(r, "payments").
		WhereJSON("processor_response.response_code", "00").
		WhereJSONOp("meta.a-b.c_d", "!=", 5).
		OrWhereJSON("meta.flag", true).
		OrWhereJSONOp("meta.ratio", "=", 2.0).
		Where("country", "FR")
	if _, err := b.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := `SELECT * FROM "payments" WHERE ("processor_response" #>> ARRAY['response_code']::text[]) = $1` +
		` AND ("meta" #>> ARRAY['a-b','c_d']::text[]) != $2 OR ("meta" #>> ARRAY['flag']::text[]) = $3` +
		` OR ("meta" #>> ARRAY['ratio']::text[]) = $4 AND "country" = $5`
	if r.last() != want || !reflect.DeepEqual(r.args[0], []any{"00", "5", "true", "2.0", "FR"}) {
		t.Fatalf("sql = %s\nargs = %#v", r.last(), r.args[0])
	}
}

func TestJSONFilterText(t *testing.T) {
	type myString string
	for value, want := range map[any]string{
		"x": "x", myString("y"): "y", 0: "0", int8(-3): "-3", int64(math.MaxInt64): "9223372036854775807",
		uint64(math.MaxUint64): "18446744073709551615", true: "true", false: "false",
		1.5: "1.5", 2.0: "2.0", 0.0: "0.0", -1.0: "-1.0", 1e21: "1e+21", 1e-7: "1e-7", float32(0.1): "0.1",
		123456789.0: "123456789.0",
	} {
		got, err := jsonFilterText(value)
		if err != nil || got != want {
			t.Errorf("%#v = %q, %v; want %q", value, got, err, want)
		}
	}
	var nilPtr *string
	for _, value := range []any{nil, nilPtr, []string{"a"}, map[string]any{}, math.NaN(), math.Inf(1), math.Inf(-1), struct{}{}, []byte("x")} {
		if _, err := jsonFilterText(value); err == nil {
			t.Errorf("%#v accepted", value)
		}
	}
}

func TestWhereJSONRefusalsSendNoSQL(t *testing.T) {
	r := &recordingExecer{}
	base := newBuilder(r, "payments")
	for name, b := range map[string]Builder{
		"no segment":       base.WhereJSON("processor_response", "00"),
		"empty segment":    base.WhereJSON("processor_response..code", "00"),
		"trailing dot":     base.WhereJSON("processor_response.", "00"),
		"quote segment":    base.WhereJSON("processor_response.co'de", "00"),
		"space segment":    base.WhereJSON("processor_response.co de", "00"),
		"bad field":        base.WhereJSON("Processor.code", "00"),
		"operator <":       base.WhereJSONOp("processor_response.code", "<", "00"),
		"operator LIKE":    base.OrWhereJSONOp("processor_response.code", "LIKE", "00"),
		"null value":       base.WhereJSON("processor_response.code", nil),
		"array value":      base.OrWhereJSON("processor_response.code", []any{"00"}),
		"map value":        base.WhereJSON("processor_response.code", map[string]any{"a": 1}),
		"nan value":        base.WhereJSON("processor_response.code", math.NaN()),
		"after valid json": base.WhereJSON("processor_response.code", "00").WhereJSON("bad", 1),
	} {
		if _, err := b.Get(context.Background()); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if r.calls != 0 {
		t.Fatalf("refused JSON filters sent SQL: %v", r.sql)
	}
}

func TestOrderByNullsSQL(t *testing.T) {
	r := &recordingExecer{}
	b := newBuilder(r, "items").OrderByNulls("val", "asc", "first").OrderByNulls("id", "DESC", " Last ").OrderBy("tag", "ASC")
	if _, err := b.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if want := `SELECT * FROM "items" ORDER BY "val" ASC NULLS FIRST, "id" DESC NULLS LAST, "tag" ASC`; r.last() != want {
		t.Fatalf("sql = %s", r.last())
	}
	for _, nulls := range []string{"MIDDLE", "", "first last"} {
		if _, err := newBuilder(r, "items").OrderByNulls("val", "ASC", nulls).Get(context.Background()); err != errInvalidBuilderNulls {
			t.Fatalf("%q = %v", nulls, err)
		}
	}
	if _, err := newBuilder(r, "items").OrderByNulls("val", "SIDEWAYS", "FIRST").Get(context.Background()); err != errInvalidBuilderDirection {
		t.Fatalf("direction = %v", err)
	}
	if r.calls != 1 {
		t.Fatalf("refused ordering sent SQL: %v", r.sql)
	}
}

func TestFieldHistorySQL(t *testing.T) {
	r := &recordingExecer{}
	from := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	to := time.Date(2026, 1, 2, 4, 0, 0, 0, time.UTC)
	b := newBuilder(r, "hist").PrimaryKey("code").Where("code", "k1").Select("val").OrderBy("val", "DESC").Limit(1).Offset(2).Distinct()
	if _, err := b.FieldHistory(context.Background(), "val", &from, &to); err != nil {
		t.Fatal(err)
	}
	want := `SELECT "code", "val" FROM "hist" FOR SYSTEM_TIME BETWEEN '2026-01-02T02:04:05Z' AND '2026-01-02T04:00:00Z' WHERE "code" = $1`
	if r.last() != want || !reflect.DeepEqual(r.args[0], []any{"k1"}) {
		t.Fatalf("sql = %s %v", r.last(), r.args[0])
	}
	if _, err := newBuilder(r, "hist").FieldHistory(context.Background(), "id", nil, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(r.last(), `SELECT "id" FROM "hist" FOR SYSTEM_TIME BETWEEN '1970-01-01T00:00:00Z' AND '`) {
		t.Fatalf("default window = %s", r.last())
	}
	// A temporal clause on the builder is not applied.
	if _, err := newBuilder(r, "hist").AsOf(to).FieldHistory(context.Background(), "val", &from, &to); err != nil || strings.Contains(r.last(), "AS OF") {
		t.Fatalf("as of applied: %v %s", err, r.last())
	}
	calls := r.calls
	for _, field := range []string{"", "Val", "val;", `va"l`} {
		if _, err := newBuilder(r, "hist").FieldHistory(context.Background(), field, nil, nil); err != errInvalidBuilderIdentifier {
			t.Fatalf("field %q = %v", field, err)
		}
	}
	if _, err := newBuilder(r, "hist").FieldHistory(context.Background(), "val", &to, &from); err != errInvalidHistoryRange {
		t.Fatalf("reversed = %v", err)
	}
	if r.calls != calls {
		t.Fatalf("refused history sent SQL: %v", r.sql[calls:])
	}
}

func TestRevertBuilderSQL(t *testing.T) {
	r := &recordingExecer{result: &QueryResult{RowCount: 4}}
	from := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	to := from.Add(time.Minute)
	b := newRevertBuilder(r, "wallets").Between(from, to)
	sql, err := b.ToSQL()
	if err != nil || sql != "REVERT FROM wallets BETWEEN '2026-01-02T03:04:05Z' AND '2026-01-02T03:05:05Z'" {
		t.Fatalf("sql = %q %v", sql, err)
	}
	withActor := b.Actor("ops'o''ps")
	sql, _ = withActor.ToSQL()
	if sql != "REVERT FROM wallets WHERE actor = 'ops''o''''ps' BETWEEN '2026-01-02T03:04:05Z' AND '2026-01-02T03:05:05Z'" {
		t.Fatalf("actor sql = %q", sql)
	}
	if plain, _ := b.ToSQL(); strings.Contains(plain, "actor") {
		t.Fatal("Actor mutated the parent builder")
	}
	result, err := withActor.Execute(context.Background())
	if err != nil || result.Applied != 4 || r.calls != 1 || r.last() != sql {
		t.Fatalf("execute = %+v %v %q", result, err, r.last())
	}
	for name, rb := range map[string]RevertBuilder{
		"no window":       newRevertBuilder(r, "wallets"),
		"reversed":        newRevertBuilder(r, "wallets").Between(to, from),
		"uppercase":       newRevertBuilder(r, "Wallets").Between(from, to),
		"dash":            newRevertBuilder(r, "my-wallets").Between(from, to),
		"empty":           newRevertBuilder(r, "").Between(from, to),
		"zero time":       newRevertBuilder(r, "wallets").Between(time.Time{}, to),
		"actor no window": newRevertBuilder(r, "wallets").Actor("a"),
	} {
		if _, err := rb.Execute(context.Background()); err == nil {
			t.Errorf("%s accepted", name)
		}
		if _, err := rb.ToSQL(); err == nil {
			t.Errorf("%s ToSQL accepted", name)
		}
	}
	if r.calls != 1 {
		t.Fatalf("refused REVERT sent SQL: %v", r.sql)
	}
}

func TestRevertPreviewSQLAndDecode(t *testing.T) {
	r := &recordingExecer{result: &QueryResult{RowCount: 3, Rows: []map[string]any{
		{"primary_key": "a", "action": "delete", "current_values": `{"id":"a","balance":9007199254740993}`, "restored_values": nil},
		{"primary_key": "b", "action": "restore", "current_values": nil, "restored_values": []byte(`{"id":"b","balance":1}`)},
		{"primary_key": "c", "action": "update", "current_values": `{"id":"c","balance":2}`, "restored_values": `{"id":"c","balance":1}`},
	}}}
	from := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	b := newRevertBuilder(r, "wallets").Actor("o'k").Between(from, from.Add(time.Minute))
	sql, _ := b.ToSQL()
	previewSQL, err := b.PreviewSQL()
	if err != nil || previewSQL != sql+" PREVIEW" {
		t.Fatalf("preview sql = %q %v", previewSQL, err)
	}
	got, err := b.Preview(context.Background())
	if err != nil || r.calls != 1 || r.last() != previewSQL {
		t.Fatalf("preview = %+v %v %q", got, err, r.last())
	}
	want := RevertPreview{Count: 3, Rows: []RevertPreviewRow{
		{PrimaryKey: "a", Action: RevertActionDelete, Current: map[string]any{"id": "a", "balance": json.Number("9007199254740993")}},
		{PrimaryKey: "b", Action: RevertActionRestore, Restored: map[string]any{"id": "b", "balance": json.Number("1")}},
		{PrimaryKey: "c", Action: RevertActionUpdate, Current: map[string]any{"id": "c", "balance": json.Number("2")}, Restored: map[string]any{"id": "c", "balance": json.Number("1")}},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("preview = %+v, want %+v", got, want)
	}
	if empty, err := newRevertBuilder(&recordingExecer{}, "wallets").Between(from, from).Preview(context.Background()); err != nil || empty.Count != 0 || empty.Rows == nil {
		t.Fatalf("empty preview = %+v %v", empty, err)
	}

	for name, rb := range map[string]RevertBuilder{
		"no window": newRevertBuilder(r, "wallets"),
		"reversed":  newRevertBuilder(r, "wallets").Between(from.Add(time.Second), from),
		"dash":      newRevertBuilder(r, "my-wallets").Between(from, from),
		"actor":     newRevertBuilder(r, "wallets").Actor("").Between(from, from),
	} {
		if _, err := rb.Preview(context.Background()); err == nil {
			t.Errorf("%s preview accepted", name)
		}
		if _, err := rb.PreviewSQL(); err == nil {
			t.Errorf("%s PreviewSQL accepted", name)
		}
	}
	if r.calls != 1 {
		t.Fatalf("refused preview sent SQL: %v", r.sql)
	}

	for name, row := range map[string]map[string]any{
		"action":    {"primary_key": "a", "action": "drop", "current_values": nil, "restored_values": nil},
		"key":       {"primary_key": nil, "action": "delete", "current_values": nil, "restored_values": nil},
		"json":      {"primary_key": "a", "action": "delete", "current_values": "{bad", "restored_values": nil},
		"not obj":   {"primary_key": "a", "action": "delete", "current_values": "[1]", "restored_values": nil},
		"trailing":  {"primary_key": "a", "action": "delete", "current_values": `{"a":1} {}`, "restored_values": nil},
		"type":      {"primary_key": "a", "action": "delete", "current_values": int64(1), "restored_values": nil},
		"long text": {"primary_key": "a", "action": strings.Repeat("é", 500), "current_values": nil, "restored_values": nil},
	} {
		bad := newRevertBuilder(&recordingExecer{result: &QueryResult{Rows: []map[string]any{row}}}, "wallets").Between(from, from)
		_, err := bad.Preview(context.Background())
		if err == nil {
			t.Errorf("%s decoded", name)
		} else if len(err.Error()) > 300 {
			t.Errorf("%s error not truncated: %d bytes", name, len(err.Error()))
		}
	}
}

func TestDescribeEntityAndFindFieldsParsing(t *testing.T) {
	r := &recordingExecer{result: &QueryResult{Rows: []map[string]any{
		{"entity": "a", "fields": int64(3), "primary_key": "id", "tenant_scoped": false},
		{"entity": "b", "fields": int64(2), "primary_key": "code", "tenant_scoped": true},
	}}}
	got, err := describeEntity(context.Background(), r, "b")
	if err != nil || got == nil || *got != (SchemaEntity{Entity: "b", Fields: 2, PrimaryKey: "code", TenantScoped: true}) || r.last() != "SHOW ENTITIES" {
		t.Fatalf("describe = %+v %v %q", got, err, r.last())
	}
	if got, err := describeEntity(context.Background(), r, "zzz"); got != nil || err != nil {
		t.Fatalf("absent = %+v %v", got, err)
	}
	calls := r.calls
	for _, name := range []string{"", "a-b", "a;DROP", "a b"} {
		if _, err := describeEntity(context.Background(), r, name); err == nil {
			t.Fatalf("%q accepted", name)
		}
	}
	if r.calls != calls {
		t.Fatal("invalid describe sent SQL")
	}
	r.result = &QueryResult{Rows: []map[string]any{
		{"entity": "a", "field": "code", "type": "string"},
		{"entity": "a", "field": "id", "type": "string"},
		{"entity": "b", "field": "code", "type": "int64", "unique": true},
	}}
	fields, err := findFields(context.Background(), r, "code")
	if err != nil || len(fields) != 2 || fields[0].Entity != "a" || fields[1].Entity != "b" || !fields[1].Unique || r.last() != "SHOW FIELDS" {
		t.Fatalf("fields = %+v %v", fields, err)
	}
	none, err := findFields(context.Background(), r, "nope")
	if err != nil || none == nil || len(none) != 0 {
		t.Fatalf("none = %#v %v", none, err)
	}
}

func TestSchemaCLICommands(t *testing.T) {
	if _, err := NewSchemaCLIRunner(""); err == nil {
		t.Fatal("empty binary accepted")
	}
	if _, err := NewSchemaCLIRunner("  "); err == nil {
		t.Fatal("blank binary accepted")
	}
	r, err := NewSchemaCLIRunner("/opt/mdb")
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, got []string, err error, want ...string) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %q %v\nwant %q", name, got, err, want)
		}
	}
	got, err := r.PlanCommand(" d.yaml ", SchemaPlanOptions{Current: "c.yaml"})
	check("plan current", got, err, "/opt/mdb", "schema", "plan", "--current", "c.yaml", "--desired", "d.yaml")
	got, err = r.PlanCommand("d.yaml", SchemaPlanOptions{Catalog: "cat.yaml"})
	check("plan catalog", got, err, "/opt/mdb", "schema", "plan", "--catalog", "cat.yaml", "--desired", "d.yaml")
	got, err = r.ApplyCommand("d.yaml", SchemaApplyOptions{Current: "c.yaml", Output: "o.yaml"})
	check("apply output", got, err, "/opt/mdb", "schema", "apply", "--current", "c.yaml", "--desired", "d.yaml", "--output", "o.yaml")
	got, err = r.ApplyCommand("d.yaml", SchemaApplyOptions{
		Catalog: "cat.yaml", AllowBackfill: true, ConfirmDestructive: true, AllowOffline: true, DryRun: true,
		Data: "w.log", KeyFile: "k.bin", AsUser: "root", AuditFile: "a.jsonl",
	})
	check("apply all flags", got, err, "/opt/mdb", "schema", "apply", "--catalog", "cat.yaml", "--desired", "d.yaml",
		"--allow-backfill", "--confirm-destructive", "--allow-offline", "--dry-run",
		"--data", "w.log", "--key-file", "k.bin", "--as-user", "root", "--audit-file", "a.jsonl")
	got, err = r.ApplyDDLCommand("m.sql", SchemaApplyOptions{Catalog: "cat.yaml", DryRun: true})
	check("apply-ddl dry", got, err, "/opt/mdb", "schema", "apply-ddl", "--catalog", "cat.yaml", "--sql", "m.sql", "--dry-run")
	got, err = r.ApplyDDLCommand("m.sql", SchemaApplyOptions{Current: "c.yaml", Output: "o.yaml", AllowBackfill: true, AsUser: "ops"})
	check("apply-ddl output", got, err, "/opt/mdb", "schema", "apply-ddl", "--current", "c.yaml", "--sql", "m.sql", "--output", "o.yaml", "--allow-backfill", "--as-user", "ops")
	got, err = r.ApplyDDLCommand("m.sql", SchemaApplyOptions{Current: "c.yaml", DryRun: true})
	check("apply-ddl dry current", got, err, "/opt/mdb", "schema", "apply-ddl", "--current", "c.yaml", "--sql", "m.sql", "--dry-run")

	for name, build := range map[string]func() ([]string, error){
		"plan no desired":      func() ([]string, error) { return r.PlanCommand(" ", SchemaPlanOptions{Current: "c"}) },
		"plan no source":       func() ([]string, error) { return r.PlanCommand("d", SchemaPlanOptions{}) },
		"plan both sources":    func() ([]string, error) { return r.PlanCommand("d", SchemaPlanOptions{Current: "c", Catalog: "k"}) },
		"apply catalog+output": func() ([]string, error) { return r.ApplyCommand("d", SchemaApplyOptions{Catalog: "k", Output: "o"}) },
		"apply no output":      func() ([]string, error) { return r.ApplyCommand("d", SchemaApplyOptions{Current: "c"}) },
		"apply-ddl no sql":     func() ([]string, error) { return r.ApplyDDLCommand("", SchemaApplyOptions{Catalog: "k"}) },
		"apply-ddl both sources": func() ([]string, error) {
			return r.ApplyDDLCommand("m", SchemaApplyOptions{Current: "c", Catalog: "k"})
		},
	} {
		if got, err := build(); err == nil {
			t.Errorf("%s accepted: %q", name, got)
		}
	}
	withEnv := r.WithDir("/tmp").WithEnv([]string{"A=1"})
	if withEnv.dir != "/tmp" || !reflect.DeepEqual(withEnv.env, []string{"A=1"}) || r.dir != "" || r.env != nil || withEnv.Binary() != "/opt/mdb" {
		t.Fatalf("runner options: %+v / %+v", withEnv, r)
	}
}

func TestSchemaCLIRunAndPublishWithoutBinary(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	r, _ := NewSchemaCLIRunner(filepath.Join(dir, "missing-miracledb"))
	if _, err := r.Run(ctx, []string{filepath.Join(dir, "missing-miracledb"), "schema"}); err == nil {
		t.Fatal("missing binary did not fail")
	}
	if _, err := r.Run(ctx, nil); err == nil {
		t.Fatal("empty command accepted")
	}
	schema := filepath.Join(dir, "schema.yaml")
	if err := os.WriteFile(schema, []byte("version: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	publisher := NewSchemaDDLPublisher(r)
	result, err := publisher.Publish(ctx, schema, []string{" ", ""}, SchemaPublishOptions{})
	if err != nil || !result.Successful() || !strings.Contains(result.Stdout, "0 DDL") {
		t.Fatalf("empty publish = %+v %v", result, err)
	}
	if _, err := publisher.Publish(ctx, schema, []string{strings.Repeat("x", maxSchemaCLIFileBytes+1)}, SchemaPublishOptions{}); err == nil {
		t.Fatal("oversized statement accepted")
	}
	if _, err := publisher.Publish(ctx, " ", []string{"DROP TABLE x"}, SchemaPublishOptions{}); err == nil {
		t.Fatal("empty schema path accepted")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("publish left files: %v", entries)
	}
	// The lock file is created and released.
	unlock, err := lockSchemaFile(filepath.Join(dir, "schema.lock"))
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	unlock, err = lockSchemaFile(filepath.Join(dir, "schema.lock"))
	if err != nil {
		t.Fatal(err)
	}
	unlock()
}

func TestTransactionGuardResetRefusedWithoutSQL(t *testing.T) {
	tx := &Transaction{active: true}
	for name, reset := range map[string]func(context.Context) error{
		"cost": tx.ResetMaxQueryCost, "bytes": tx.ResetMaxBytesRead,
		"window": tx.ResetMaxTemporalWindow, "timeout": tx.ResetStatementTimeout,
	} {
		// tx.driver is nil: any SQL sent would panic.
		if err := reset(context.Background()); err != errTransactionGuardReset {
			t.Fatalf("%s = %v", name, err)
		}
	}
	if !strings.Contains(errTransactionGuardReset.Error(), "SET LOCAL value already ends with the transaction") {
		t.Fatalf("message = %q", errTransactionGuardReset.Error())
	}
}

func TestSchemaCLIEmptyEnvIsEmpty(t *testing.T) {
	r, _ := NewSchemaCLIRunner("/usr/bin/env")
	empty := r.WithEnv([]string{})
	if empty.env == nil || len(empty.env) != 0 {
		t.Fatalf("empty env = %#v", empty.env)
	}
	if inherit := empty.WithEnv(nil); inherit.env != nil {
		t.Fatalf("nil env = %#v", inherit.env)
	}
	if _, err := os.Stat("/usr/bin/env"); err != nil {
		return // no env(1) on this platform; the field checks above still ran
	}
	t.Setenv("MDB_PARENT_ONLY", "leak")
	res, err := empty.Run(context.Background(), []string{"/usr/bin/env"})
	if err != nil || !res.Successful() || strings.TrimSpace(res.Stdout) != "" {
		t.Fatalf("empty env child saw %q (%v)", res.Stdout, err)
	}
	res, err = r.WithEnv([]string{"ONLY=1"}).Run(context.Background(), []string{"/usr/bin/env"})
	if err != nil || strings.TrimSpace(res.Stdout) != "ONLY=1" {
		t.Fatalf("explicit env child saw %q (%v)", res.Stdout, err)
	}
	res, err = r.Run(context.Background(), []string{"/usr/bin/env"})
	if err != nil || !strings.Contains(res.Stdout, "MDB_PARENT_ONLY=leak") {
		t.Fatalf("inherited env child saw %q (%v)", res.Stdout, err)
	}
}

func TestEstimatedPlanRejectsNonFiniteAndNegative(t *testing.T) {
	for _, cost := range []string{"NaN", "nan", "Inf", "+Inf", "-Inf", "infinity", "1e999"} {
		plan := parseEstimatedPlan(planRows("cloud_cost_usd", cost, "rows_returned", "-3"))
		if plan.CloudCostUSD != 0 || plan.RowsReturned != nil {
			t.Fatalf("%s: cost %v rows %v", cost, plan.CloudCostUSD, plan.RowsReturned)
		}
	}
	zero := parseEstimatedPlan(planRows("rows_returned", "0"))
	if zero.RowsReturned == nil || *zero.RowsReturned != 0 {
		t.Fatalf("zero rows = %v", zero.RowsReturned)
	}
}

func TestRevertActorRefusesEmptyAndNUL(t *testing.T) {
	r := &recordingExecer{}
	from := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, actor := range []string{"", "a\x00b", "\x00"} {
		b := newRevertBuilder(r, "wallets").Actor(actor).Between(from, from.Add(time.Second))
		if _, err := b.Execute(context.Background()); err != errInvalidRevertActor {
			t.Fatalf("%q = %v", actor, err)
		}
	}
	if r.calls != 0 {
		t.Fatalf("refused actor sent SQL: %v", r.sql)
	}
}
