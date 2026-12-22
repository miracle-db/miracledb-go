package miracledb

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBuilderAggregateSQLAndParameterOrder(t *testing.T) {
	recorder := &recordingQueryer{result: &QueryResult{Rows: []map[string]any{{"total": int64(7)}}}}
	b := newBuilder(recorder, "orders").
		SelectAgg(" count ", "*", "total").
		SelectAgg("sum", "amount", "revenue").
		GroupBy("country").
		Where("active", true).
		Having("total", ">", 2).
		Having("country", "!=", nil).
		OrderBy("country", "ASC").
		Limit(10).
		Offset(3)

	result, err := b.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	wantSQL := `SELECT "country", COUNT(*) AS "total", SUM("amount") AS "revenue" FROM "orders" WHERE "active" = $1 GROUP BY "country" HAVING "total" > $2 AND "country" IS NOT NULL ORDER BY "country" ASC LIMIT $3 OFFSET $4`
	if recorder.sql != wantSQL || !reflect.DeepEqual(recorder.args, []any{true, 2, 10, 3}) {
		t.Fatalf("query = %s %#v", recorder.sql, recorder.args)
	}
	if result.Rows[0]["total"] != int64(7) {
		t.Fatalf("transport value converted: %#v", result.Rows[0]["total"])
	}
}

func TestBuilderAggregateProjectionSemanticsAndBranches(t *testing.T) {
	recorder := &recordingQueryer{}
	base := newBuilder(recorder, "orders").Select("country").SelectAgg("count", "*", "total").GroupBy("country")
	left := base.Select("region").GroupBy("region")
	right := base.SelectAgg("max", "amount", "largest")

	if _, err := left.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT "region", COUNT(*) AS "total" FROM "orders" GROUP BY "region"` {
		t.Fatalf("Select cleared aggregate or GroupBy failed to replace: %s", recorder.sql)
	}
	if _, err := right.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT "country", COUNT(*) AS "total", MAX("amount") AS "largest" FROM "orders" GROUP BY "country"` {
		t.Fatalf("branch contaminated: %s", recorder.sql)
	}
	base.aggregates[0].alias = "mutated"
	base.groups[0] = "mutated"
	if left.aggregates[0].alias != "total" || right.groups[0] != "country" {
		t.Fatal("aggregate/group slices share backing storage")
	}

	if _, err := newBuilder(recorder, "orders").SelectAgg("avg", "amount", "average").Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT AVG("amount") AS "average" FROM "orders"` {
		t.Fatalf("aggregate-only projection used implicit star: %s", recorder.sql)
	}
}

func TestBuilderAggregateValidationHasZeroIO(t *testing.T) {
	tests := []struct {
		name string
		b    func(*recordingQueryer) Builder
		want error
	}{
		{"function", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").SelectAgg("median", "amount", "value")
		}, errInvalidBuilderAggregate},
		{"star", func(r *recordingQueryer) Builder { return newBuilder(r, "orders").SelectAgg("sum", "*", "value") }, errInvalidBuilderIdentifier},
		{"column injection", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").SelectAgg("sum", "amount) FROM users --", "value")
		}, errInvalidBuilderIdentifier},
		{"alias injection", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").SelectAgg("sum", "amount", "value, secret")
		}, errInvalidBuilderIdentifier},
		{"empty groups", func(r *recordingQueryer) Builder { return newBuilder(r, "orders").GroupBy() }, errInvalidBuilderGrouping},
		{"duplicate groups", func(r *recordingQueryer) Builder { return newBuilder(r, "orders").GroupBy("country", "country") }, errInvalidBuilderGrouping},
		{"having alone", func(r *recordingQueryer) Builder { return newBuilder(r, "orders").Having("total", ">", 1) }, errInvalidBuilderHaving},
		{"having expression", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").GroupBy("country").Having("COUNT(*)", ">", 1)
		}, errInvalidBuilderIdentifier},
		{"unknown having", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").SelectAgg("count", "*", "total").Having("amount", ">", 1)
		}, errInvalidBuilderHaving},
		{"ungrouped projection", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").Select("country").SelectAgg("count", "*", "total")
		}, errInvalidBuilderProjection},
		{"duplicate alias", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").SelectAgg("min", "amount", "value").SelectAgg("max", "amount", "value")
		}, errInvalidBuilderProjection},
		{"group collision", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").GroupBy("country").SelectAgg("count", "*", "country")
		}, errInvalidBuilderProjection},
		{"project collision", func(r *recordingQueryer) Builder {
			return newBuilder(r, "orders").Select("country").GroupBy("country").SelectAgg("count", "*", "country")
		}, errInvalidBuilderProjection},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if _, err := tt.b(recorder).Plan(context.Background()); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if recorder.calls != 0 {
				t.Fatalf("invalid aggregate plan performed I/O: %d", recorder.calls)
			}
		})
	}
}

func TestBuilderAggregateFindAndMutationsHaveZeroIO(t *testing.T) {
	builders := []Builder{
		newBuilder(nil, "orders").SelectAgg("count", "*", "total"),
		newBuilder(nil, "orders").GroupBy("country"),
		newBuilder(nil, "orders").GroupBy("country").Having("country", "=", "CI"),
	}
	for _, template := range builders {
		recorder := &recordingQueryer{}
		template.executor = recorder
		if _, err := template.Find(context.Background(), "o1"); !errors.Is(err, errFindBuilderClauses) {
			t.Fatalf("Find error = %v", err)
		}
		mutations := []func() error{
			func() error { _, err := template.Insert(context.Background(), map[string]any{"id": "o1"}); return err },
			func() error {
				_, err := template.Where("id", "o1").Update(context.Background(), map[string]any{"amount": 1})
				return err
			},
			func() error {
				_, err := template.AllRows().Update(context.Background(), map[string]any{"amount": 1})
				return err
			},
			func() error { _, err := template.Where("id", "o1").Delete(context.Background()); return err },
			func() error { _, err := template.AllRows().Delete(context.Background()); return err },
		}
		for _, mutate := range mutations {
			if err := mutate(); !errors.Is(err, errMutationBuilderClauses) {
				t.Fatalf("mutation error = %v", err)
			}
		}
		if recorder.calls != 0 {
			t.Fatalf("invalid terminal performed I/O: %d", recorder.calls)
		}
	}
}

func TestBuilderAggregateFirstErrorTemporalPlanAndParameterCap(t *testing.T) {
	recorder := &recordingQueryer{}
	bad := newBuilder(recorder, "orders").SelectAgg("median", "amount", "value").GroupBy()
	if _, err := bad.Get(context.Background()); !errors.Is(err, errInvalidBuilderAggregate) {
		t.Fatalf("first error replaced: %v", err)
	}

	ts := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
	b := newBuilder(recorder, "orders").AsOf(ts).SelectAgg("count", "*", "total").Having("total", ">=", 4)
	if _, err := b.Plan(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := `EXPLAIN SELECT COUNT(*) AS "total" FROM "orders" FOR SYSTEM_TIME AS OF '2026-04-05T06:07:08Z' HAVING "total" >= $1`
	if recorder.sql != want || !reflect.DeepEqual(recorder.args, []any{4}) {
		t.Fatalf("temporal plan = %s %#v", recorder.sql, recorder.args)
	}

	capBuilder := newBuilder(recorder, "orders").SelectAgg("count", "*", "total")
	// Seed state directly: testing the wire cap does not require quadratic
	// repeated cloning of 65k intermediate builders.
	capBuilder.having = make([]builderPredicate, 65535)
	for i := 0; i < 65535; i++ {
		capBuilder.having[i] = builderPredicate{column: "total", op: ">", value: strconv.Itoa(i)}
	}
	if _, err := capBuilder.Limit(1).Get(context.Background()); err == nil || !strings.Contains(err.Error(), "65535") {
		t.Fatalf("parameter cap error = %v", err)
	}
	if recorder.calls != 1 {
		t.Fatalf("parameter cap reached transport: calls=%d", recorder.calls)
	}
}

func TestBuilderAggregateOutputScopeValidation(t *testing.T) {
	r := &recordingQueryer{}
	base := newBuilder(r, "customers")
	for _, b := range []Builder{
		base.Select("country", "country").GroupBy("country"),
		base.Select("country").GroupBy("country", "age").Having("age", ">", 1),
		base.SelectAgg("COUNT", "*", "n").OrderBy("age", "ASC"),
	} {
		if _, err := b.Get(context.Background()); err == nil {
			t.Error("invalid output scope accepted")
		}
		if _, err := b.Plan(context.Background()); err == nil {
			t.Error("invalid output plan accepted")
		}
	}
	if r.calls != 0 {
		t.Fatalf("invalid output scope performed %d queries", r.calls)
	}
}
