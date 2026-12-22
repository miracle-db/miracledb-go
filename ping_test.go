package miracledb

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPingRejectsUninitializedHandles(t *testing.T) {
	for _, ping := range []func(context.Context) error{new(Client).Ping, new(Pool).Ping} {
		var typed *Error
		if err := ping(context.Background()); !errors.As(err, &typed) {
			t.Fatalf("expected typed initialization error, got %v", err)
		}
	}
}

func TestPoolPingAlreadyCanceledDoesNotAcquire(t *testing.T) {
	pool, err := NewPoolWithOptions(context.Background(), ConnectionConfig{Host: "127.0.0.1", Port: 1}, PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	before := pool.Stats()
	err = pool.Ping(ctx)
	var typed *Error
	if !errors.Is(err, context.Canceled) || !errors.As(err, &typed) {
		t.Fatalf("expected typed cancellation, got %v", err)
	}
	if pool.Stats() != before {
		t.Fatal("already canceled ping acquired a connection")
	}
}

func TestE2EPingClientAndPool(t *testing.T) {
	client, ctx := connectOrSkip(t)
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := client.Ping(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("pre-canceled ping damaged client: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}
	var typed *Error
	if err := client.Ping(ctx); !errors.As(err, &typed) {
		t.Fatalf("closed client: %v", err)
	}

	pool, err := NewPoolWithOptions(ctx, mdbTestConfig(t), PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if stats := pool.Stats(); stats.AcquiredConns != 0 || stats.TotalConns != 1 {
		t.Fatalf("ping leaked lease: %+v", stats)
	}
	lease, err := pool.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	blocked, cancelBlocked := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelBlocked()
	err = pool.Ping(blocked)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &typed) {
		t.Fatalf("expected typed acquisition deadline, got %v", err)
	}
	lease.Release()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("pool not reusable: %v", err)
	}
	pool.Close()
	if err := pool.Ping(ctx); !errors.As(err, &typed) {
		t.Fatalf("closed pool: %v", err)
	}
}
