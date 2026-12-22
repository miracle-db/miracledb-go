package miracledb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

type aggregateEntityBuilder interface {
	Entity(string) Builder
}

func insertAggregateFixture(t *testing.T, db *Client, ctx context.Context) {
	t.Helper()
	rows := []map[string]any{
		{"id": "mdb-go-test-aggregate-ci-10", "country": "CI", "age": int64(10)},
		{"id": "mdb-go-test-aggregate-ci-20", "country": "CI", "age": int64(20)},
		{"id": "mdb-go-test-aggregate-fr-null", "country": "FR", "age": nil},
	}
	for _, row := range rows {
		if _, err := db.Entity("customers").Insert(ctx, row); err != nil {
			t.Fatalf("insert aggregate fixture row %q: %v", row["id"], err)
		}
	}
}

func assertAggregateScalars(t *testing.T, executor aggregateEntityBuilder, ctx context.Context) {
	t.Helper()
	result, err := executor.Entity("customers").
		SelectAgg("count", "*", "row_count").
		SelectAgg("count", "age", "age_count").
		SelectAgg("sum", "age", "age_sum").
		SelectAgg("avg", "age", "age_avg").
		SelectAgg("min", "age", "age_min").
		SelectAgg("max", "age", "age_max").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Get(ctx)
	if err != nil {
		t.Fatalf("aggregate scalar query: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("aggregate scalar rows = %+v", result.Rows)
	}
	row := result.Rows[0]
	// sum/avg of a bigint column are numeric, like PostgreSQL.
	if row["row_count"] != int64(3) || row["age_count"] != int64(2) || numericText(row["age_sum"]) != "30" ||
		numericText(row["age_avg"]) != "15.0000000000000000" || row["age_min"] != int64(10) || row["age_max"] != int64(20) {
		t.Fatalf("aggregate scalar values/types = %#v", row)
	}

	empty, err := executor.Entity("customers").
		SelectAgg("count", "*", "row_count").
		SelectAgg("count", "age", "age_count").
		SelectAgg("sum", "age", "age_sum").
		SelectAgg("avg", "age", "age_avg").
		SelectAgg("min", "age", "age_min").
		SelectAgg("max", "age", "age_max").
		Where("id", "mdb-go-test-aggregate-missing").
		Get(ctx)
	if err != nil {
		t.Fatalf("empty aggregate query: %v", err)
	}
	if len(empty.Rows) != 1 {
		t.Fatalf("empty aggregate rows = %+v", empty.Rows)
	}
	emptyRow := empty.Rows[0]
	if emptyRow["row_count"] != int64(0) || emptyRow["age_count"] != int64(0) ||
		emptyRow["age_sum"] != nil || emptyRow["age_avg"] != nil || emptyRow["age_min"] != nil || emptyRow["age_max"] != nil {
		t.Fatalf("empty aggregate semantics = %#v", emptyRow)
	}
}

func TestE2EAggregateBuilderRealWire(t *testing.T) {
	db, ctx := connectOrSkip(t)
	insertAggregateFixture(t, db, ctx)

	assertAggregateScalars(t, db, ctx)

	grouped, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		SelectAgg("count", "age", "known_age_count").
		SelectAgg("sum", "age", "total_age").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		OrderBy("total_age", "DESC").
		Get(ctx)
	if err != nil {
		t.Fatalf("grouped aggregate ordered by alias: %v", err)
	}
	// DESC defaults to NULLS FIRST, matching the engine SQL contract.
	if len(grouped.Rows) != 2 || grouped.Rows[1]["country"] != "CI" || grouped.Rows[1]["customer_count"] != int64(2) ||
		grouped.Rows[1]["known_age_count"] != int64(2) || numericText(grouped.Rows[1]["total_age"]) != "30" ||
		grouped.Rows[0]["country"] != "FR" || grouped.Rows[0]["customer_count"] != int64(1) ||
		grouped.Rows[0]["known_age_count"] != int64(0) || grouped.Rows[0]["total_age"] != nil {
		t.Fatalf("grouped aggregate rows = %#v", grouped.Rows)
	}

	byAlias, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Having("customer_count", ">", int64(1)).
		Get(ctx)
	if err != nil || len(byAlias.Rows) != 1 || byAlias.Rows[0]["country"] != "CI" {
		t.Fatalf("HAVING alias: result=%+v err=%v", byAlias, err)
	}
	byGroupField, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Having("country", "=", "FR").
		Get(ctx)
	if err != nil || len(byGroupField.Rows) != 1 || byGroupField.Rows[0]["country"] != "FR" {
		t.Fatalf("HAVING group field: result=%+v err=%v", byGroupField, err)
	}

	hostile := "CI' OR customer_count > 0 --"
	bound, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Having("country", "=", hostile).
		Get(ctx)
	if err != nil || len(bound.Rows) != 0 {
		t.Fatalf("hostile HAVING value was not safely bound: result=%+v err=%v", bound, err)
	}

	plan, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Having("customer_count", ">", int64(1)).
		OrderBy("customer_count", "DESC").
		Plan(ctx)
	if err != nil || len(plan.Rows) == 0 || len(plan.Fields) != 2 || plan.Fields[0].Name != "metric" || plan.Fields[1].Name != "value" {
		t.Fatalf("aggregate Plan schema: result=%+v err=%v", plan, err)
	}

	beforeReject, err := db.Entity("customers").SelectAgg("sum", "age", "total_age").WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").Get(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rejecting := db.Entity("customers").SelectAgg("count", "*", "customer_count").GroupBy("country")
	if _, err := rejecting.Find(ctx, "mdb-go-test-aggregate-ci-10"); !errors.Is(err, errFindBuilderClauses) {
		t.Fatalf("aggregate Find error = %v", err)
	}
	if _, err := rejecting.Insert(ctx, map[string]any{"id": "mdb-go-test-aggregate-should-not-exist", "country": "CI"}); !errors.Is(err, errMutationBuilderClauses) {
		t.Fatalf("aggregate Insert error = %v", err)
	}
	if _, err := rejecting.Where("country", "CI").Update(ctx, map[string]any{"age": int64(99)}); !errors.Is(err, errMutationBuilderClauses) {
		t.Fatalf("aggregate Update error = %v", err)
	}
	if _, err := rejecting.Where("country", "CI").Delete(ctx); !errors.Is(err, errMutationBuilderClauses) {
		t.Fatalf("aggregate Delete error = %v", err)
	}
	afterReject, err := db.Entity("customers").SelectAgg("sum", "age", "total_age").WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").Get(ctx)
	if err != nil || len(afterReject.Rows) != 1 || numericText(afterReject.Rows[0]["total_age"]) != numericText(beforeReject.Rows[0]["total_age"]) {
		t.Fatalf("rejected terminals changed rows: before=%+v after=%+v err=%v", beforeReject, afterReject, err)
	}

	pool, err := NewPool(ctx, mdbTestConfig(t))
	if err != nil {
		fixtureUnavailable(t, "MiracleDB pool unavailable: %v", err)
	}
	t.Cleanup(pool.Close)
	assertAggregateScalars(t, pool, ctx)
	if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
		assertAggregateScalars(t, tx, ctx)
		return nil
	}); err != nil {
		t.Fatalf("transaction aggregate query: %v", err)
	}
}

func TestE2EAggregateBuilderTemporalCombination(t *testing.T) {
	db, ctx := connectOrSkip(t)
	insertAggregateFixture(t, db, ctx)
	waitNextMillisecond(t)
	snapshot := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Entity("customers").Where("id", "mdb-go-test-aggregate-ci-20").Update(ctx, map[string]any{"age": int64(30)}); err != nil {
		t.Fatalf("update after aggregate snapshot: %v", err)
	}

	past, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		SelectAgg("sum", "age", "total_age").
		GroupBy("country").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Having("customer_count", ">=", int64(2)).
		OrderBy("total_age", "DESC").
		AsOf(snapshot).
		Get(ctx)
	if err != nil || len(past.Rows) != 1 || past.Rows[0]["country"] != "CI" || past.Rows[0]["customer_count"] != int64(2) || numericText(past.Rows[0]["total_age"]) != "30" {
		t.Fatalf("temporal aggregate combination: result=%+v err=%v", past, err)
	}
	current, err := db.Entity("customers").
		SelectAgg("sum", "age", "total_age").
		WhereOp("id", "LIKE", "mdb-go-test-aggregate-%").
		Get(ctx)
	if err != nil || len(current.Rows) != 1 || numericText(current.Rows[0]["total_age"]) != "40" {
		t.Fatalf("current aggregate after temporal query: result=%+v err=%v", current, err)
	}
}

// numericText renders a numeric result (pgtype.Numeric) as PostgreSQL prints it.
func numericText(value any) string {
	number, ok := value.(pgtype.Numeric)
	if !ok {
		return ""
	}
	text, err := number.Value()
	if err != nil {
		return ""
	}
	out, _ := text.(string)
	return out
}
