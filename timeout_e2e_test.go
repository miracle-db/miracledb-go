package miracledb

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"
)

func TestE2EStatementTimeoutOnClientAndPoolConnections(t *testing.T) {
	cfg := mdbTestConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	probe, err := New(ctx, cfg)
	if err != nil {
		t.Skipf("MiracleDB test server unavailable: %v", err)
	}
	_ = probe.Close(ctx)
	uri := &url.URL{
		Scheme: "postgresql", Host: fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		User: url.UserPassword(cfg.User, "options=not-a-setting"), Path: "/" + cfg.Database,
	}
	query := url.Values{
		"sslmode": {"disable"}, "options": {"-c statement_timeout=0"},
	}
	uri.RawQuery = query.Encode()
	for name, dsn := range map[string]string{
		"fields": "",
		"uri":    uri.String(),
		"keyword": fmt.Sprintf("host=%s port=%d user=%s dbname=%s sslmode=disable options='-c statement_timeout=0' password='options=not-a-setting'",
			quoteLibpqValue(cfg.Host), cfg.Port, quoteLibpqValue(cfg.User), quoteLibpqValue(cfg.Database)),
	} {
		t.Run(name, func(t *testing.T) {
			config := cfg
			config.ConnectionString = dsn
			config.StatementTimeoutMillis = 1234
			client, err := New(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(ctx)
			result, err := client.Query(ctx, "SHOW statement_timeout")
			if err != nil || len(result.Rows) != 1 || result.Rows[0]["statement_timeout"] != "1234" {
				t.Fatalf("client timeout not applied: result=%v err=%v", result, err)
			}
			pool, err := NewPool(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			first, err := pool.pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer first.Release()
			// Holding the first connection forces creation of another.
			second, err := pool.pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer second.Release()
			for _, conn := range []*Client{{conn: first.Conn()}, {conn: second.Conn()}} {
				result, err := conn.Query(ctx, "SHOW statement_timeout")
				if err != nil || len(result.Rows) != 1 || result.Rows[0]["statement_timeout"] != "1234" {
					t.Fatalf("pool timeout not applied: result=%v err=%v", result, err)
				}
			}
			first.Release()
			second.Release()
			pool.pool.Reset()
			result, err = pool.Query(ctx, "SHOW statement_timeout")
			if err != nil || len(result.Rows) != 1 || result.Rows[0]["statement_timeout"] != "1234" {
				t.Fatalf("replacement timeout not applied: result=%v err=%v", result, err)
			}
		})
	}
}
