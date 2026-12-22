package miracledb

// Tests E2E du SDK Go MiracleDB.
//
// Prérequis : un serveur MiracleDB qui tourne sur 127.0.0.1:5432
// avec le schéma sdks/go/testdata/schema.yaml. Override via
// MDB_TEST_HOST/MDB_TEST_PORT env vars.
//
// Run :
//
//	# Terminal 1 :
//	cargo run --bin miracledbd -- \
//	  --schema sdks/go/testdata/schema.yaml \
//	  --data /tmp/mdb-go-test --host 127.0.0.1 --port 5432
//
//	# Terminal 2 :
//	cd sdks/go
//	go test -v -run E2E
//
// Sans configuration explicite, serveur indisponible -> skip local.
// Avec MDB_TEST_* ou MDB_REQUIRE_E2E=1, fixture absente -> échec.

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

func mdbTestConfig(t *testing.T) ConnectionConfig {
	t.Helper()
	host := os.Getenv("MDB_TEST_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	// Handle strconv.Atoi err. Si
	// MDB_TEST_PORT est mal formé, fail-fast avec message explicite
	// au lieu de silencieusement utiliser le port 0 (= confusion sur
	// le diag de l'échec de connexion).
	port := 5432
	if portStr := os.Getenv("MDB_TEST_PORT"); portStr != "" {
		parsed, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatalf("invalid MDB_TEST_PORT %q: %v", portStr, err)
		}
		port = parsed
	}
	user := os.Getenv("MDB_TEST_USER")
	if user == "" {
		user = "miracle"
	}
	db := os.Getenv("MDB_TEST_DB")
	if db == "" {
		db = "app"
	}
	return ConnectionConfig{
		Host:                     host,
		Port:                     uint16(port),
		User:                     user,
		Database:                 db,
		ConnectionTimeoutSeconds: 2,
	}
}

// connectOrSkip tente la connexion + cleanup state. Skip si le
// serveur n'est pas joignable ou si le schéma attendu est absent, uniquement
// sans configuration explicite. En CI, l'absence de fixture doit faire échouer.
func connectOrSkip(t *testing.T) (*Client, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	cfg := mdbTestConfig(t)
	db, err := New(ctx, cfg)
	if err != nil {
		fixtureUnavailable(t, "MiracleDB server not available on %s:%d: %v", cfg.Host, cfg.Port, err)
	}
	// Cleanup state des runs précédentes. Si fail
	// (schéma absent, permissions), on close avant de skip pour
	// ne pas laisser de connexion pendante.
	if _, err := db.Exec(ctx, "DELETE FROM customers WHERE id LIKE 'mdb-go-test-%'"); err != nil {
		_ = db.Close(ctx)
		fixtureUnavailable(t, "MiracleDB server on %s:%d doesn't have expected schema: %v",
			cfg.Host, cfg.Port, err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(ctx, "DELETE FROM customers WHERE id LIKE 'mdb-go-test-%'")
		_ = db.Close(ctx)
	})
	return db, ctx
}

func fixtureUnavailable(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv("MDB_REQUIRE_E2E") == "1" || hasTestConfig("MDB_TEST_") {
		t.Fatalf(format, args...)
	}
	t.Skipf(format, args...)
}

func hasTestConfig(prefix string) bool {
	for _, key := range []string{"HOST", "PORT", "USER", "PASSWORD", "DB", "CERT"} {
		if os.Getenv(prefix+key) != "" {
			return true
		}
	}
	return false
}

func waitNextMillisecond(t *testing.T) {
	t.Helper()
	start := time.Now().UnixMilli()
	for time.Now().UnixMilli() <= start {
		time.Sleep(time.Millisecond)
	}
}

func TestE2EInsertSelectDelete(t *testing.T) {
	db, ctx := connectOrSkip(t)
	if _, err := db.Exec(ctx,
		"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
		"mdb-go-test-001", "FR", 30,
	); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}

	res, err := db.Query(ctx,
		"SELECT * FROM customers WHERE id = $1",
		"mdb-go-test-001",
	)
	if err != nil {
		t.Fatalf("SELECT failed: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(res.Rows))
	}
	if got := res.Rows[0]["country"]; got != "FR" {
		t.Errorf("want country=FR, got %v", got)
	}
}

func TestE2EFluentCRUD(t *testing.T) {
	db, ctx := connectOrSkip(t)
	id := "mdb-go-test-builder-crud"
	guardID := id + "-guard"
	if _, err := db.Entity("customers").Insert(ctx, map[string]any{"id": guardID, "country": "FR", "age": int64(50)}); err != nil {
		t.Fatal(err)
	}

	inserted, err := db.Entity("customers").Insert(ctx, map[string]any{
		"age": int64(30), "country": "CI", "id": id,
	})
	if err != nil || inserted.Command != "INSERT" || inserted.RowCount != 1 {
		t.Fatalf("builder INSERT failed: result=%+v err=%v", inserted, err)
	}
	if _, err := db.Entity("customers").Insert(ctx, map[string]any{
		"age": int64(25), "country": "CI", "id": id + "-duplicate",
	}); err != nil {
		t.Fatalf("duplicate projection fixture failed: %v", err)
	}

	found, err := db.Entity("customers").Select("id", "country", "age").Find(ctx, id)
	if err != nil || len(found.Rows) != 1 || found.Rows[0]["country"] != "CI" {
		t.Fatalf("builder Find failed: result=%+v err=%v", found, err)
	}

	if _, err := db.Entity("customers").Select().AllRows().Delete(ctx); err == nil {
		t.Fatal("empty Select should refuse before mutation")
	}
	scoped, err := db.Entity("customers").Where("country", "FR").Find(ctx, id)
	if err != nil || len(scoped.Rows) != 0 {
		t.Fatalf("Find lost scope: %+v %v", scoped, err)
	}
	distinct, err := db.Entity("customers").Select("country").WhereOp("id", "LIKE", id+"%").Distinct().OrderBy("country", "ASC").Get(ctx)
	if err != nil || len(distinct.Rows) != 2 || distinct.Rows[0]["country"] != "CI" || distinct.Rows[1]["country"] != "FR" {
		t.Fatalf("DISTINCT failed: %+v %v", distinct, err)
	}
	guardedFind, err := db.Entity("customers").WhereOp("id", "LIKE", id+"%").Where("country", "CI").OrWhere("age", int64(999)).Find(ctx, guardID)
	if err != nil || len(guardedFind.Rows) != 0 {
		t.Fatalf("Find OR escaped primary-key scope: %+v %v", guardedFind, err)
	}
	updated, err := db.Entity("customers").Where("id", id).AllRows().Update(ctx, map[string]any{"age": int64(31)})
	if err != nil || updated.Command != "UPDATE" || updated.RowCount != 1 {
		t.Fatalf("builder UPDATE failed: result=%+v err=%v", updated, err)
	}

	selected, err := db.Entity("customers").Select("age").Where("id", id).Get(ctx)
	if err != nil || len(selected.Rows) != 1 || selected.Rows[0]["age"] != int64(31) {
		t.Fatalf("builder Get after update failed: result=%+v err=%v", selected, err)
	}

	deleted, err := db.Entity("customers").Where("id", id).AllRows().Delete(ctx)
	if err != nil || deleted.Command != "DELETE" || deleted.RowCount != 1 {
		t.Fatalf("builder DELETE failed: result=%+v err=%v", deleted, err)
	}
	guard, err := db.Entity("customers").Find(ctx, guardID)
	if err != nil || len(guard.Rows) != 1 || guard.Rows[0]["age"] != int64(50) {
		t.Fatalf("guard row changed: %+v %v", guard, err)
	}
}

func TestE2ETemporalAsOfAndBetween(t *testing.T) {
	db, ctx := connectOrSkip(t)
	id := "mdb-go-test-temporal"
	before := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Exec(ctx,
		"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
		id, "FR", int64(25),
	); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	waitNextMillisecond(t)
	between := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Exec(ctx, "UPDATE customers SET age = $1 WHERE id = $2", int64(42), id); err != nil {
		t.Fatalf("UPDATE failed: %v", err)
	}
	waitNextMillisecond(t)
	after := time.Now().UTC()

	past, err := db.Query(ctx,
		"SELECT age FROM customers "+AsOfClause(between)+" WHERE id = $1",
		id,
	)
	if err != nil {
		t.Fatalf("AS OF failed: %v", err)
	}
	if len(past.Rows) != 1 || past.Rows[0]["age"] != int64(25) {
		t.Fatalf("want past age 25, got %+v", past.Rows)
	}

	history, err := db.Query(ctx,
		"SELECT age FROM customers "+BetweenClause(before, after)+" WHERE id = $1",
		id,
	)
	if err != nil {
		t.Fatalf("BETWEEN failed: %v", err)
	}
	if len(history.Rows) != 2 ||
		history.Rows[0]["age"] != int64(25) ||
		history.Rows[1]["age"] != int64(42) {
		t.Fatalf("want history ages [25 42], got %+v", history.Rows)
	}
}

func TestE2EFluentTemporalAndPlan(t *testing.T) {
	db, ctx := connectOrSkip(t)
	id := "mdb-go-test-builder-temporal-plan"
	before := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Entity("customers").Insert(ctx, map[string]any{"id": id, "country": "CI", "age": int64(11)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	snapshot := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Entity("customers").Where("id", id).Update(ctx, map[string]any{"age": int64(12)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	after := time.Now().UTC()

	past, err := db.Entity("customers").Select("age").Where("country", "CI").AsOf(snapshot).Find(ctx, id)
	if err != nil || len(past.Rows) != 1 || past.Rows[0]["age"] != int64(11) {
		t.Fatalf("fluent AsOf/Find lost scope: result=%+v err=%v", past, err)
	}
	history, err := db.Entity("customers").Select("age").Where("id", id).History(before, after).Get(ctx)
	if err != nil || len(history.Rows) != 2 || history.Rows[0]["age"] != int64(11) || history.Rows[1]["age"] != int64(12) {
		t.Fatalf("fluent History: result=%+v err=%v", history, err)
	}

	plan, err := db.Entity("customers").Where("id", id).AsOf(snapshot).Plan(ctx)
	if err != nil || len(plan.Rows) == 0 || len(plan.Fields) != 2 || plan.Fields[0].Name != "metric" || plan.Fields[1].Name != "value" {
		t.Fatalf("fluent Plan schema: result=%+v err=%v", plan, err)
	}
	if _, err := db.Entity("customers").Where("id", id).AsOf(snapshot).AllRows().Update(ctx, map[string]any{"age": int64(99)}); err == nil {
		t.Fatal("temporal update must refuse")
	}
	if _, err := db.Entity("customers").Where("id", id).History(before, after).AllRows().Delete(ctx); err == nil {
		t.Fatal("temporal delete must refuse")
	}
	aggregate, err := db.Entity("customers").
		SelectAgg("count", "*", "customer_count").
		SelectAgg("sum", "age", "total_age").
		GroupBy("country").
		Where("id", id).
		Having("customer_count", "=", int64(1)).
		Get(ctx)
	if err != nil || len(aggregate.Rows) != 1 || aggregate.Rows[0]["country"] != "CI" || aggregate.Rows[0]["customer_count"] != int64(1) || numericText(aggregate.Rows[0]["total_age"]) != "12" {
		t.Fatalf("fluent aggregate: result=%+v err=%v", aggregate, err)
	}
	current, err := db.Entity("customers").Select("age").Find(ctx, id)
	if err != nil || len(current.Rows) != 1 || current.Rows[0]["age"] != int64(12) {
		t.Fatalf("Plan mutated row: result=%+v err=%v", current, err)
	}
}

func TestE2ERevertSQL(t *testing.T) {
	db, ctx := connectOrSkip(t)
	id := "mdb-go-test-revert"
	from := time.Now().UTC()
	waitNextMillisecond(t)
	if _, err := db.Exec(ctx,
		"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
		id, "FR", int64(7),
	); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	waitNextMillisecond(t)
	to := time.Now().UTC()

	sql, err := RevertSQL("customers", from, to, nil)
	if err != nil {
		t.Fatalf("RevertSQL failed: %v", err)
	}
	revert, err := db.Exec(ctx, sql)
	if err != nil {
		t.Fatalf("REVERT failed: %v", err)
	}
	if revert.Command != "REVERT" {
		t.Fatalf("want command REVERT, got %q", revert.Command)
	}
	current, err := db.Query(ctx, "SELECT id FROM customers WHERE id = $1", id)
	if err != nil {
		t.Fatalf("SELECT after REVERT failed: %v", err)
	}
	if len(current.Rows) != 0 {
		t.Fatalf("row should be gone after REVERT, got %+v", current.Rows)
	}
}

func TestE2EPreparedStatement(t *testing.T) {
	db, ctx := connectOrSkip(t)
	insert, err := db.Prepare(ctx,
		"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
	)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	for i := 0; i < 3; i++ {
		id := "mdb-go-test-" + strconv.Itoa(100+i)
		if _, err := insert.Execute(ctx, id, "DE", 20+i); err != nil {
			t.Fatalf("insert iter %d: %v", i, err)
		}
	}
	res, err := db.Query(ctx,
		"SELECT id FROM customers WHERE country = $1 ORDER BY id",
		"DE",
	)
	if err != nil {
		t.Fatalf("SELECT failed: %v", err)
	}
	if len(res.Rows) < 3 {
		t.Errorf("want at least 3 rows, got %d", len(res.Rows))
	}
}

func TestE2ESchemaDiscovery(t *testing.T) {
	db, ctx := connectOrSkip(t)
	entities, err := db.SchemaEntities(ctx)
	if err != nil {
		t.Fatalf("SchemaEntities failed: %v", err)
	}
	var customers *SchemaEntity
	for i := range entities {
		if entities[i].Entity == "customers" {
			customers = &entities[i]
			break
		}
	}
	if customers == nil {
		t.Fatalf("customers entity not found in %+v", entities)
	}
	if customers.PrimaryKey != "id" || customers.Fields != 3 || customers.TenantScoped {
		t.Fatalf("customers entity parsed wrong: %+v", *customers)
	}

	fields, err := db.SchemaFields(ctx, "customers")
	if err != nil {
		t.Fatalf("SchemaFields failed: %v", err)
	}
	var idField *SchemaField
	for i := range fields {
		if fields[i].Field == "id" {
			idField = &fields[i]
			break
		}
	}
	if idField == nil {
		t.Fatalf("id field not found in %+v", fields)
	}
	if !idField.Primary || !idField.Required {
		t.Fatalf("id field parsed wrong: %+v", *idField)
	}

	country, err := db.FindField(ctx, "customers", "country")
	if err != nil {
		t.Fatalf("FindField failed: %v", err)
	}
	if country == nil || country.Type != "iso_country_code" {
		t.Fatalf("country field parsed wrong: %+v", country)
	}

	allFields, err := db.SchemaFields(ctx, "")
	if err != nil {
		t.Fatalf("SchemaFields all failed: %v", err)
	}
	foundAge := false
	for _, field := range allFields {
		if field.Entity == "customers" && field.Field == "age" {
			foundAge = true
			break
		}
	}
	if !foundAge {
		t.Fatalf("age field not found in all fields: %+v", allFields)
	}
}
