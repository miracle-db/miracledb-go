package miracledb

// Tests unit du parsing Schema Discovery (= sans
// serveur, sur des rows synthétiques type pgx).

import "testing"

func TestParseSchemaEntities(t *testing.T) {
	rows := []map[string]any{
		{
			"entity":        "customers",
			"fields":        int64(3),
			"primary_key":   "id",
			"tenant_scoped": false,
		},
		{
			"entity":        "orders",
			"fields":        int64(2),
			"primary_key":   "oid",
			"tenant_scoped": true,
		},
	}
	got := parseSchemaEntities(rows)
	if len(got) != 2 {
		t.Fatalf("want 2 entities, got %d", len(got))
	}
	if got[0].Entity != "customers" || got[0].Fields != 3 || got[0].PrimaryKey != "id" || got[0].TenantScoped {
		t.Errorf("customers parsed wrong: %+v", got[0])
	}
	if got[1].Entity != "orders" || !got[1].TenantScoped {
		t.Errorf("orders parsed wrong: %+v", got[1])
	}
}

func TestParseSchemaFields(t *testing.T) {
	rows := []map[string]any{
		{
			"entity":   "customers",
			"field":    "id",
			"type":     "string",
			"required": true,
			"primary":  true,
			"unique":   false,
		},
		{
			"entity":   "customers",
			"field":    "email",
			"type":     "email_address",
			"required": true,
			"primary":  false,
			"unique":   true,
		},
	}
	got := parseSchemaFields(rows)
	if len(got) != 2 {
		t.Fatalf("want 2 fields, got %d", len(got))
	}
	if got[0].Field != "id" || got[0].Type != "string" || !got[0].Primary {
		t.Errorf("id field parsed wrong: %+v", got[0])
	}
	if got[1].Type != "email_address" || !got[1].Unique || got[1].Primary {
		t.Errorf("email field parsed wrong: %+v", got[1])
	}
}

func TestRowExtractors(t *testing.T) {
	// Robustesse : clés absentes ou mauvais type → valeurs zéro.
	row := map[string]any{
		"s":     "hello",
		"i":     int64(42),
		"i32":   int32(7),
		"b":     true,
		"wrong": 3.14,
	}
	if rowString(row, "s") != "hello" {
		t.Error("rowString failed")
	}
	if rowString(row, "missing") != "" {
		t.Error("rowString missing should be empty")
	}
	if rowString(row, "wrong") != "" {
		t.Error("rowString wrong-type should be empty")
	}
	if rowInt64(row, "i") != 42 {
		t.Error("rowInt64 int64 failed")
	}
	if rowInt64(row, "i32") != 7 {
		t.Error("rowInt64 int32 failed")
	}
	if rowInt64(row, "missing") != 0 {
		t.Error("rowInt64 missing should be 0")
	}
	if !rowBool(row, "b") {
		t.Error("rowBool failed")
	}
	if rowBool(row, "missing") {
		t.Error("rowBool missing should be false")
	}
}
