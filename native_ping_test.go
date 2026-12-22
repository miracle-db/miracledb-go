package miracledb

import (
	"testing"
	"time"
)

// Exercise the actual driver probes, not the SDK SHOW-based workaround.
func TestE2ENativePgxPingAndIdlePoolReuse(t *testing.T) {
	client, ctx := connectOrSkip(t)
	if err := client.conn.Ping(ctx); err != nil {
		t.Fatalf("native pgx comment-only ping failed: %v", err)
	}
	pool, err := NewPoolWithOptions(ctx, mdbTestConfig(t), PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	lease, err := pool.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	physical := lease.Conn()
	lease.Release()
	// pgxpool v5.5 validates idle connections with its native Ping after 1s.
	timer := time.NewTimer(1100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	lease, err = pool.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if lease.Conn() != physical {
		t.Fatal("healthy idle connection replaced by native ping validation")
	}
}
