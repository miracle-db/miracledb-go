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

type recordingQueryer struct {
	calls  int
	sql    string
	args   []any
	result *QueryResult
	err    error
}

func TestBuilderDistinctOrBindingAndFind(t *testing.T) {
	r := &recordingQueryer{}
	hostile := "x' OR 1=1 --"
	b := newBuilder(r, "users").Select("id").OrWhere("name", hostile).OrWhereOp("name", "!=", nil).WhereOp("age", ">=", 18).Distinct().Distinct()
	if _, err := b.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := `SELECT DISTINCT "id" FROM "users" WHERE "name" = $1 OR "name" IS NOT NULL AND "age" >= $2`
	if r.sql != want || !reflect.DeepEqual(r.args, []any{hostile, 18}) {
		t.Fatalf("query = %s %#v", r.sql, r.args)
	}
	if _, err := b.Find(context.Background(), "u1"); err != nil {
		t.Fatal(err)
	}
	want = `SELECT DISTINCT "id" FROM "users" WHERE ("name" = $1 OR "name" IS NOT NULL AND "age" >= $2) AND "id" = $3 LIMIT $4`
	if r.sql != want || !reflect.DeepEqual(r.args, []any{hostile, 18, "u1", 1}) {
		t.Fatalf("find = %s %#v", r.sql, r.args)
	}
	if _, err := b.Plan(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(r.sql, `EXPLAIN SELECT DISTINCT`) || strings.Contains(r.sql, hostile) {
		t.Fatalf("unsafe plan: %s", r.sql)
	}
}

func TestBuilderDistinctOrImmutableBranches(t *testing.T) {
	b := newBuilder(&recordingQueryer{}, "users").Where("a", 1)
	left := b.Distinct().OrWhere("b", 2)
	right := b.Where("c", 3)
	leftSQL, _ := left.selectSQL()
	rightSQL, _ := right.selectSQL()
	baseSQL, _ := b.selectSQL()
	if leftSQL != `SELECT DISTINCT * FROM "users" WHERE "a" = $1 OR "b" = $2` || rightSQL != `SELECT * FROM "users" WHERE "a" = $1 AND "c" = $2` || baseSQL != `SELECT * FROM "users" WHERE "a" = $1` {
		t.Fatalf("branches: %s / %s / %s", leftSQL, rightSQL, baseSQL)
	}
}

func TestBuilderDistinctOrInvalidZeroIO(t *testing.T) {
	for _, build := range []func(Builder) Builder{
		func(b Builder) Builder { return b.OrWhere("id;DROP", 1) },
		func(b Builder) Builder { return b.OrWhereOp("id", "= 1 OR", 1) },
		func(b Builder) Builder { return b.OrWhereOp("id", ">", nil) },
	} {
		r := &recordingQueryer{}
		b := build(newBuilder(r, "users"))
		if _, err := b.Get(context.Background()); err == nil {
			t.Fatal("invalid OR accepted")
		}
		if _, err := b.Find(context.Background(), 1); err == nil {
			t.Fatal("invalid Find accepted")
		}
		if r.calls != 0 {
			t.Fatal("invalid builder performed I/O")
		}
	}
	for _, operation := range []string{"insert", "update", "delete"} {
		r := &recordingQueryer{}
		b := newBuilder(r, "users").Distinct().AllRows()
		var err error
		switch operation {
		case "insert":
			_, err = b.Insert(context.Background(), map[string]any{"id": 1})
		case "update":
			_, err = b.Update(context.Background(), map[string]any{"id": 1})
		case "delete":
			_, err = b.Delete(context.Background())
		}
		if !errors.Is(err, errMutationBuilderClauses) || r.calls != 0 {
			t.Fatalf("%s: error=%v calls=%d", operation, err, r.calls)
		}
	}
}

func TestBuilderOrMutationAndParameterCap(t *testing.T) {
	r := &recordingQueryer{}
	b := newBuilder(r, "users").OrWhere("id", "u1").OrWhere("id", "u2")
	if _, err := b.Update(context.Background(), map[string]any{"active": true}); err != nil {
		t.Fatal(err)
	}
	if r.sql != `UPDATE "users" SET "active" = $1 WHERE "id" = $2 OR "id" = $3` || !reflect.DeepEqual(r.args, []any{true, "u1", "u2"}) {
		t.Fatalf("update = %s %#v", r.sql, r.args)
	}
	if _, err := b.Delete(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.sql != `DELETE FROM "users" WHERE "id" = $1 OR "id" = $2` {
		t.Fatal(r.sql)
	}
	// Build internal predicate storage linearly; public chaining is tested above.
	b = newBuilder(r, "users").Distinct()
	predicate, err := newBuilderPredicate("id", "=", "u1")
	if err != nil {
		t.Fatal(err)
	}
	predicate.connector = "OR"
	b.predicates = make([]builderPredicate, 65535)
	for i := range b.predicates {
		b.predicates[i] = predicate
	}
	if _, err := b.Get(context.Background()); err != nil {
		t.Fatalf("exact cap: %v", err)
	}
	calls := r.calls
	if _, err := b.OrWhere("id", "u2").Get(context.Background()); err == nil {
		t.Fatal("over cap accepted")
	}
	if _, err := b.Find(context.Background(), "u3"); err == nil {
		t.Fatal("Find over cap accepted")
	}
	if r.calls != calls {
		t.Fatal("over cap performed I/O")
	}
}

func TestBuilderTemporalSQLAndParameterOrder(t *testing.T) {
	tests := []struct {
		name  string
		build func(Builder) Builder
		want  string
	}{
		{"as of", func(b Builder) Builder {
			return b.AsOf(time.Date(2026, 5, 21, 16, 30, 45, 123456000, time.FixedZone("CEST", 2*60*60)))
		}, `SELECT "id" FROM "users" FOR SYSTEM_TIME AS OF '2026-05-21T14:30:45.123456Z' WHERE "tenant_id" = $1 ORDER BY "id" DESC LIMIT $2 OFFSET $3`},
		{"history", func(b Builder) Builder {
			return b.History(
				time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
				time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
			)
		}, `SELECT "id" FROM "users" FOR SYSTEM_TIME BETWEEN '2026-01-01T00:00:00Z' AND '2026-02-01T00:00:00Z' WHERE "tenant_id" = $1 ORDER BY "id" DESC LIMIT $2 OFFSET $3`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			b := tt.build(newBuilder(recorder, "users").Select("id").Where("tenant_id", "t1")).OrderBy("id", "DESC").Limit(3).Offset(2)
			if _, err := b.Get(context.Background()); err != nil {
				t.Fatal(err)
			}
			if recorder.sql != tt.want || !reflect.DeepEqual(recorder.args, []any{"t1", 3, 2}) {
				t.Fatalf("query = %s %#v", recorder.sql, recorder.args)
			}
		})
	}
}

func TestBuilderTemporalBranchesAndFind(t *testing.T) {
	recorder := &recordingQueryer{}
	base := newBuilder(recorder, "users").Select("id").Where("tenant_id", "t1").OrderBy("id", "DESC").Limit(8).Offset(4)
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	temporal := base.AsOf(ts)
	plain := base.Where("active", true)

	if _, err := temporal.Find(context.Background(), "u1"); err != nil {
		t.Fatal(err)
	}
	want := `SELECT "id" FROM "users" FOR SYSTEM_TIME AS OF '2026-01-02T03:04:05Z' WHERE ("tenant_id" = $1) AND "id" = $2 LIMIT $3`
	if recorder.sql != want || !reflect.DeepEqual(recorder.args, []any{"t1", "u1", 1}) {
		t.Fatalf("find = %s %#v", recorder.sql, recorder.args)
	}
	if temporal.temporal == "" || plain.temporal != "" || base.temporal != "" {
		t.Fatal("temporal branch state leaked")
	}
}

func TestBuilderPlanUsesExactSelect(t *testing.T) {
	recorder := &recordingQueryer{result: &QueryResult{Command: "EXPLAIN"}}
	b := newBuilder(recorder, "users").AsOf(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)).Where("tenant_id", "t1").Limit(2)
	result, err := b.Plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result != recorder.result || recorder.calls != 1 {
		t.Fatalf("plan result/calls = %+v/%d", result, recorder.calls)
	}
	want := `EXPLAIN SELECT * FROM "users" FOR SYSTEM_TIME AS OF '2026-01-01T00:00:00Z' WHERE "tenant_id" = $1 LIMIT $2`
	if recorder.sql != want || !reflect.DeepEqual(recorder.args, []any{"t1", 2}) || strings.Contains(recorder.sql, "ANALYZE") {
		t.Fatalf("plan = %s %#v", recorder.sql, recorder.args)
	}
}

func TestBuilderTemporalValidationHasZeroIO(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		b    func(*recordingQueryer) Builder
		want error
	}{
		{"zero", func(r *recordingQueryer) Builder { return newBuilder(r, "users").AsOf(time.Time{}) }, errInvalidBuilderTimestamp},
		{"before epoch", func(r *recordingQueryer) Builder {
			return newBuilder(r, "users").AsOf(time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC))
		}, errInvalidBuilderTimestamp},
		{"after range", func(r *recordingQueryer) Builder {
			return newBuilder(r, "users").AsOf(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))
		}, errInvalidBuilderTimestamp},
		{"reversed", func(r *recordingQueryer) Builder { return newBuilder(r, "users").History(now.Add(time.Second), now) }, errInvalidHistoryRange},
		{"asof then history", func(r *recordingQueryer) Builder { return newBuilder(r, "users").AsOf(now).History(now, now) }, errConflictingTemporal},
		{"history then asof", func(r *recordingQueryer) Builder { return newBuilder(r, "users").History(now, now).AsOf(now) }, errConflictingTemporal},
		{"asof twice", func(r *recordingQueryer) Builder { return newBuilder(r, "users").AsOf(now).AsOf(now) }, errConflictingTemporal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if _, err := tt.b(recorder).Get(context.Background()); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if recorder.calls != 0 {
				t.Fatalf("invalid temporal builder performed I/O: %d", recorder.calls)
			}
		})
	}

	recorder := &recordingQueryer{}
	bad := newBuilder(recorder, "users").AsOf(time.Time{})
	if _, err := bad.Find(context.Background(), nil); !errors.Is(err, errInvalidBuilderTimestamp) {
		t.Fatalf("Find replaced deferred first error: %v", err)
	}
	if recorder.calls != 0 {
		t.Fatalf("invalid Find performed I/O: %d", recorder.calls)
	}

	recorder = &recordingQueryer{}
	if _, err := newBuilder(recorder, "users").History(now, now).Get(context.Background()); err != nil {
		t.Fatalf("equal history bounds rejected: %v", err)
	}
}

func TestBuilderTemporalRefusesEveryMutation(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		run  func(Builder) error
	}{
		{"insert", func(b Builder) error {
			_, err := b.Insert(context.Background(), map[string]any{"id": "u1"})
			return err
		}},
		{"update", func(b Builder) error {
			_, err := b.Where("id", "u1").Update(context.Background(), map[string]any{"age": 2})
			return err
		}},
		{"all rows update", func(b Builder) error {
			_, err := b.AllRows().Update(context.Background(), map[string]any{"age": 2})
			return err
		}},
		{"delete", func(b Builder) error { _, err := b.Where("id", "u1").Delete(context.Background()); return err }},
		{"all rows delete", func(b Builder) error { _, err := b.AllRows().Delete(context.Background()); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if err := tt.run(newBuilder(recorder, "users").AsOf(now)); !errors.Is(err, errTemporalBuilderMutation) {
				t.Fatalf("error = %v", err)
			}
			if recorder.calls != 0 {
				t.Fatalf("temporal mutation performed I/O: %d", recorder.calls)
			}
		})
	}
}

func (r *recordingQueryer) Query(_ context.Context, sql string, args ...any) (*QueryResult, error) {
	r.calls++
	r.sql = sql
	r.args = append([]any(nil), args...)
	return r.result, r.err
}

func TestBuilderSelectBindsValuesAndClauses(t *testing.T) {
	recorder := &recordingQueryer{result: &QueryResult{Command: "SELECT"}}
	b := newBuilder(recorder, "users").
		Select("id", "display_name").
		Where("tenant_id", "tenant-a").
		WhereOp("age", ">=", 21).
		Where("deleted_at", nil).
		OrderBy("display_name", "desc").
		Limit(20).
		Offset(5)

	result, err := b.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result != recorder.result {
		t.Fatal("Get did not return executor QueryResult")
	}
	wantSQL := `SELECT "id", "display_name" FROM "users" WHERE "tenant_id" = $1 AND "age" >= $2 AND "deleted_at" IS NULL ORDER BY "display_name" DESC LIMIT $3 OFFSET $4`
	if recorder.sql != wantSQL {
		t.Fatalf("SQL\n got: %s\nwant: %s", recorder.sql, wantSQL)
	}
	if want := []any{"tenant-a", 21, 20, 5}; !reflect.DeepEqual(recorder.args, want) {
		t.Fatalf("args = %#v, want %#v", recorder.args, want)
	}
}

func TestBuilderNullComparisons(t *testing.T) {
	recorder := &recordingQueryer{}
	_, err := newBuilder(recorder, "users").WhereOp("a", "!=", nil).WhereOp("b", "<>", nil).Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT * FROM "users" WHERE "a" IS NOT NULL AND "b" IS NOT NULL` || len(recorder.args) != 0 {
		t.Fatalf("unexpected null query: %s %#v", recorder.sql, recorder.args)
	}

	bad := newBuilder(recorder, "users").WhereOp("age", ">", nil)
	if _, err := bad.Get(context.Background()); !errors.Is(err, errInvalidBuilderOperator) {
		t.Fatalf("error = %v", err)
	}
	if recorder.calls != 1 {
		t.Fatalf("invalid comparison performed I/O: calls=%d", recorder.calls)
	}
}

func TestBuilderTypedNilPredicates(t *testing.T) {
	var absent *string
	var absentSlice []string
	var absentMap map[string]string
	for _, tt := range []struct {
		name  string
		build func(Builder) Builder
		want  string
	}{
		{"where", func(b Builder) Builder { return b.Where("name", absent) }, `SELECT * FROM "users" WHERE "name" IS NULL`},
		{"not equal", func(b Builder) Builder { return b.WhereOp("name", "!=", absent) }, `SELECT * FROM "users" WHERE "name" IS NOT NULL`},
		{"alternate not equal", func(b Builder) Builder { return b.OrWhereOp("name", "<>", absent) }, `SELECT * FROM "users" WHERE "name" IS NOT NULL`},
		{"having", func(b Builder) Builder { return b.SelectAgg("COUNT", "*", "count").Having("count", "=", absent) }, `SELECT COUNT(*) AS "count" FROM "users" HAVING "count" IS NULL`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if _, err := tt.build(newBuilder(recorder, "users")).Get(context.Background()); err != nil {
				t.Fatal(err)
			}
			if recorder.sql != tt.want || len(recorder.args) != 0 {
				t.Fatalf("query = %s %#v", recorder.sql, recorder.args)
			}
		})
	}

	recorder := &recordingQueryer{}
	if _, err := newBuilder(recorder, "users").WhereOp("name", "<", absent).Get(context.Background()); !errors.Is(err, errInvalidBuilderOperator) || recorder.calls != 0 {
		t.Fatalf("typed nil comparison: error=%v calls=%d", err, recorder.calls)
	}
	if _, err := newBuilder(recorder, "users").Find(context.Background(), absent); err == nil || recorder.calls != 0 {
		t.Fatalf("typed nil Find: error=%v calls=%d", err, recorder.calls)
	}
	var absentChannel chan string
	if _, err := newBuilder(recorder, "users").Where("name", absentChannel).Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT * FROM "users" WHERE "name" = $1` || len(recorder.args) != 1 || recorder.args[0] != absentChannel {
		t.Fatalf("channel silently became NULL: %s %#v", recorder.sql, recorder.args)
	}
	for _, value := range []any{absentSlice, absentMap} {
		if _, err := newBuilder(recorder, "users").Where("name", value).Get(context.Background()); err != nil {
			t.Fatal(err)
		}
		if recorder.sql != `SELECT * FROM "users" WHERE "name" = $1` || !reflect.DeepEqual(recorder.args, []any{value}) {
			t.Fatalf("nil container silently became NULL: %s %#v", recorder.sql, recorder.args)
		}
	}

	present := "alice"
	if _, err := newBuilder(recorder, "users").Where("name", &present).Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `SELECT * FROM "users" WHERE "name" = $1` || len(recorder.args) != 1 || recorder.args[0] != &present {
		t.Fatalf("non-nil pointer changed: %s %#v", recorder.sql, recorder.args)
	}
}

func TestBuilderInsertAndUpdateSortMapColumns(t *testing.T) {
	recorder := &recordingQueryer{}
	b := newBuilder(recorder, "users")
	values := map[string]any{"zebra": 3, "alpha": 1, "middle": 2}
	if _, err := b.Insert(context.Background(), values); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `INSERT INTO "users" ("alpha", "middle", "zebra") VALUES ($1, $2, $3)` {
		t.Fatalf("insert SQL = %s", recorder.sql)
	}
	if !reflect.DeepEqual(recorder.args, []any{1, 2, 3}) {
		t.Fatalf("insert args = %#v", recorder.args)
	}

	if _, err := b.Where("id", "u1").Update(context.Background(), values); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `UPDATE "users" SET "alpha" = $1, "middle" = $2, "zebra" = $3 WHERE "id" = $4` {
		t.Fatalf("update SQL = %s", recorder.sql)
	}
	if !reflect.DeepEqual(recorder.args, []any{1, 2, 3, "u1"}) {
		t.Fatalf("update args = %#v", recorder.args)
	}
}

func TestBuilderMutationSafetyIsAtomic(t *testing.T) {
	tests := []struct {
		name string
		run  func(Builder) error
		want error
	}{
		{"empty insert", func(b Builder) error { _, err := b.Insert(context.Background(), map[string]any{}); return err }, errEmptyBuilderValues},
		{"empty update", func(b Builder) error { _, err := b.Where("id", 1).Update(context.Background(), nil); return err }, errEmptyBuilderValues},
		{"unfiltered update", func(b Builder) error {
			_, err := b.Update(context.Background(), map[string]any{"name": "x"})
			return err
		}, errUnsafeBuilderMutation},
		{"unfiltered delete", func(b Builder) error { _, err := b.Delete(context.Background()); return err }, errUnsafeBuilderMutation},
		{"projected update", func(b Builder) error {
			_, err := b.Select("id").Where("id", 1).Update(context.Background(), map[string]any{"name": "x"})
			return err
		}, errMutationBuilderClauses},
		{"ordered delete", func(b Builder) error {
			_, err := b.OrderBy("id", "ASC").Where("id", 1).Delete(context.Background())
			return err
		}, errMutationBuilderClauses},
		{"limited delete", func(b Builder) error { _, err := b.Limit(1).Where("id", 1).Delete(context.Background()); return err }, errMutationBuilderClauses},
		{"filtered insert", func(b Builder) error {
			_, err := b.Where("id", 1).Insert(context.Background(), map[string]any{"id": 2})
			return err
		}, errInsertBuilderClauses},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if err := tt.run(newBuilder(recorder, "users")); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if recorder.calls != 0 {
				t.Fatalf("invalid mutation performed I/O: calls=%d", recorder.calls)
			}
		})
	}

	recorder := &recordingQueryer{}
	if _, err := newBuilder(recorder, "users").AllRows().Update(context.Background(), map[string]any{"active": false}); err != nil {
		t.Fatal(err)
	}
	if recorder.sql != `UPDATE "users" SET "active" = $1` {
		t.Fatalf("all-rows update SQL = %s", recorder.sql)
	}
}

func TestBuilderRejectsInjectionAndHostileValuesStayBound(t *testing.T) {
	recorder := &recordingQueryer{}
	hostile := `x'; DROP TABLE users; --`
	invalid := []Builder{
		newBuilder(recorder, "users;drop"),
		newBuilder(recorder, "users").Select("id, secret"),
		newBuilder(recorder, "users").WhereOp("id", "= $1 OR true --", 1),
		newBuilder(recorder, "users").OrderBy("id", "ASC NULLS FIRST"),
		newBuilder(recorder, "users").Limit(-1),
	}
	for _, b := range invalid {
		_, err := b.Get(context.Background())
		if err == nil {
			t.Fatal("expected validation error")
		}
		if strings.Contains(err.Error(), "drop") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("error echoed hostile input: %q", err)
		}
	}
	if recorder.calls != 0 {
		t.Fatalf("invalid builders performed I/O: calls=%d", recorder.calls)
	}

	if _, err := newBuilder(recorder, "users").Where("name", hostile).Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(recorder.sql, hostile) || !reflect.DeepEqual(recorder.args, []any{hostile}) {
		t.Fatalf("hostile value was not exclusively bound: %s %#v", recorder.sql, recorder.args)
	}
}

func TestBuilderBranchesAreIsolated(t *testing.T) {
	recorderA := &recordingQueryer{}
	base := newBuilder(recorderA, "users").Select("id").Where("tenant_id", "t1")
	left := base.Where("status", "active").OrderBy("id", "ASC")
	right := base.Where("status", "disabled")

	if _, err := left.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	leftSQL := recorderA.sql
	if _, err := right.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(recorderA.sql, "ORDER BY") || !strings.Contains(recorderA.sql, `"status" = $2`) {
		t.Fatalf("right branch contaminated: %s", recorderA.sql)
	}
	if !strings.Contains(leftSQL, "ORDER BY") {
		t.Fatalf("left branch lost order: %s", leftSQL)
	}

	base.columns[0] = "mutated"
	if left.columns[0] != "id" || right.columns[0] != "id" {
		t.Fatal("column slices share backing storage")
	}
}

func TestBuilderFindUsesFreshPrimaryKeyAndRetainsProjection(t *testing.T) {
	recorder := &recordingQueryer{}
	b := newBuilder(recorder, "users").PrimaryKey("user_id").Select("display_name").Where("tenant_id", "t1").Where("user_id", "old")
	if _, err := b.Find(context.Background(), "new"); err != nil {
		t.Fatal(err)
	}
	wantSQL := `SELECT "display_name" FROM "users" WHERE ("tenant_id" = $1 AND "user_id" = $2) AND "user_id" = $3 LIMIT $4`
	if recorder.sql != wantSQL || !reflect.DeepEqual(recorder.args, []any{"t1", "old", "new", 1}) {
		t.Fatalf("find = %s %#v", recorder.sql, recorder.args)
	}
}

func TestBuilderNilContextAndExecutorErrors(t *testing.T) {
	recorder := &recordingQueryer{err: errors.New("sentinel")}
	b := newBuilder(recorder, "users")
	if _, err := b.Get(nil); !errors.Is(err, errNilBuilderContext) {
		t.Fatalf("nil context error = %v", err)
	}
	if recorder.calls != 0 {
		t.Fatal("nil context performed I/O")
	}
	if _, err := b.Get(context.Background()); err == nil || err.Error() != "sentinel" {
		t.Fatalf("executor error = %v", err)
	}
}

func TestBuilderEntityMethodsExposeCompatibleExecutors(t *testing.T) {
	if got := (&Client{}).Entity("users"); got.entity != "users" || got.executor == nil {
		t.Fatalf("client Entity = %#v", got)
	}
	if got := (&Pool{}).Entity("users"); got.entity != "users" || got.executor == nil {
		t.Fatalf("pool Entity = %#v", got)
	}
	if got := (&Transaction{}).Entity("users"); got.entity != "users" || got.executor == nil {
		t.Fatalf("transaction Entity = %#v", got)
	}
}

func TestBuilderParameterCapAndCancelledContext(t *testing.T) {
	recorder := &recordingQueryer{}
	b := newBuilder(recorder, "users")
	values := make(map[string]any, 65536)
	for i := 0; i < 65536; i++ {
		values["c"+strconv.Itoa(i)] = i
	}
	if _, err := b.Insert(context.Background(), values); err == nil {
		t.Fatal("expected parameter refusal")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Get(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if _, err := b.Find(context.Background(), nil); err == nil {
		t.Fatal("expected null refusal")
	}
	if recorder.calls != 0 {
		t.Fatal("invalid query reached transport")
	}
}

func TestBuilderEmptySelectRefusesMutations(t *testing.T) {
	recorder := &recordingQueryer{}
	b := newBuilder(recorder, "users").Select().AllRows()
	if _, err := b.Delete(context.Background()); err == nil {
		t.Fatal("empty Select bypassed mutation refusal")
	}
	if _, err := b.Update(context.Background(), map[string]any{"age": 1}); err == nil {
		t.Fatal("empty Select allowed update")
	}
	if recorder.calls != 0 {
		t.Fatal("invalid query reached transport")
	}
}

func TestBuilderRunsThroughTransactionQuery(t *testing.T) {
	rows := &fakeRows{}
	driver := &fakeTransactionDriver{rows: rows}
	tx := &Transaction{driver: driver, active: true}
	result, err := tx.Entity("users").Where("id", "u1").Delete(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Command != "SELECT" || driver.queries != 1 || driver.execs != 0 || !rows.closed {
		t.Fatalf("builder bypassed transaction Query path: result=%+v driver=%+v", result, driver)
	}
}
