package miracledb

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ADR-0003 PR 9 : serveur dont l'AuthStore est scram_finalized, piloté par
// scripts/smoke-sdks.sh via MDB_SCRAM_TEST_*. pgx v5.5.0 (plancher du SDK)
// n'implémente pas SCRAM-SHA-256-PLUS : il doit négocier SCRAM-SHA-256
// sans binding (GS2 `n`) même quand le serveur annonce PLUS sur TLS.
func scramConfig(t *testing.T, password string) (ConnectionConfig, bool) {
	t.Helper()
	host := os.Getenv("MDB_SCRAM_TEST_HOST")
	portRaw := os.Getenv("MDB_SCRAM_TEST_PORT")
	user := os.Getenv("MDB_SCRAM_TEST_USER")
	expected := os.Getenv("MDB_SCRAM_TEST_PASSWORD")
	db := os.Getenv("MDB_SCRAM_TEST_DB")
	if host == "" || portRaw == "" || user == "" || expected == "" || db == "" {
		if os.Getenv("MDB_REQUIRE_E2E") == "1" || hasTestConfig("MDB_SCRAM_TEST_") {
			t.Fatal("incomplete required MDB_SCRAM_TEST_* configuration")
		}
		t.Skip("MDB_SCRAM_TEST_* not set")
		return ConnectionConfig{}, false
	}
	port, err := strconv.Atoi(portRaw)
	if err != nil || port < 1 || port > 65535 {
		t.Fatalf("invalid MDB_SCRAM_TEST_PORT %q: %v", portRaw, err)
	}
	if password == "" {
		password = expected
	}
	return ConnectionConfig{
		Host:                     host,
		Port:                     uint16(port),
		User:                     user,
		Password:                 password,
		Database:                 db,
		SSLMode:                  "require",
		ConnectionTimeoutSeconds: 5,
	}, true
}

func TestSCRAMLoginOverTLS(t *testing.T) {
	cfg, ok := scramConfig(t, "")
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("SCRAM login: %v", err)
	}
	defer db.Close(ctx)
	result, err := db.Query(ctx, "SELECT 1 AS one")
	if err != nil {
		t.Fatalf("query after SCRAM: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("expected one row, got %d", len(result.Rows))
	}
}

func TestSCRAMWrongPasswordIs28P01(t *testing.T) {
	cfg, ok := scramConfig(t, "definitely-wrong")
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := New(ctx, cfg)
	if err == nil {
		db.Close(ctx)
		t.Fatal("wrong password must fail")
	}
	if !strings.Contains(err.Error(), "28P01") {
		t.Fatalf("expected SQLSTATE 28P01, got %v", err)
	}
}
