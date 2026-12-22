package miracledb

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

func tlsAuthConfig(t *testing.T) (ConnectionConfig, bool) {
	t.Helper()
	host := os.Getenv("MDB_TLS_TEST_HOST")
	portRaw := os.Getenv("MDB_TLS_TEST_PORT")
	user := os.Getenv("MDB_TLS_TEST_USER")
	password := os.Getenv("MDB_TLS_TEST_PASSWORD")
	db := os.Getenv("MDB_TLS_TEST_DB")
	if host == "" || portRaw == "" || user == "" || password == "" || db == "" {
		if os.Getenv("MDB_REQUIRE_E2E") == "1" || hasTestConfig("MDB_TLS_TEST_") {
			t.Fatal("incomplete required MDB_TLS_TEST_* configuration")
		}
		t.Skip("MDB_TLS_TEST_* not set")
		return ConnectionConfig{}, false
	}
	port, err := strconv.Atoi(portRaw)
	if err != nil || port < 1 || port > 65535 {
		t.Fatalf("invalid MDB_TLS_TEST_PORT %q: %v", portRaw, err)
	}
	return ConnectionConfig{
		Host:                     host,
		Port:                     uint16(port),
		User:                     user,
		Password:                 password,
		Database:                 db,
		SSLMode:                  "require",
		ConnectionTimeoutSeconds: 2,
	}, true
}

func TestTLSAuthInsertSelectRoundtrip(t *testing.T) {
	cfg, ok := tlsAuthConfig(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("connect TLS/auth: %v", err)
	}
	defer db.Close(ctx)

	id := "mdb-go-tls-" + strconv.Itoa(os.Getpid())
	_, _ = db.Exec(ctx, "DELETE FROM customers WHERE id = $1", id)
	if _, err := db.Exec(
		ctx,
		"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
		id,
		"FR",
		int64(42),
	); err != nil {
		t.Fatalf("INSERT via TLS/auth: %v", err)
	}
	res, err := db.Query(ctx, "SELECT id, country FROM customers WHERE id = $1", id)
	if err != nil {
		t.Fatalf("SELECT via TLS/auth: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(res.Rows))
	}
	if got := res.Rows[0]["country"]; got != "FR" {
		t.Fatalf("want country FR, got %v", got)
	}
	_, _ = db.Exec(ctx, "DELETE FROM customers WHERE id = $1", id)
}
