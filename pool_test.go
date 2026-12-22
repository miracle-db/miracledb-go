package miracledb

// Tests du pool natif. Unit (sans serveur) + E2E
// (auto-skip si serveur indispo, comme e2e_test.go).

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestPoolSizingValidationAndDefaults(t *testing.T) {
	cfg := ConnectionConfig{ConnectionString: "host=127.0.0.1 port=1 pool_max_conns=2 pool_min_conns=0"}
	for _, options := range []PoolOptions{{MaxConns: -1}, {MinConns: -1}, {MaxConns: 1, MinConns: 2}, {MinConns: 3}} {
		pool, err := NewPoolWithOptions(context.Background(), cfg, options)
		var typed *Error
		if pool != nil || !errors.As(err, &typed) {
			t.Fatal("invalid sizes must return a typed error without a pool")
		}
	}
	for _, options := range []PoolOptions{{}, {MaxConns: 1}, {MaxConns: 3}} {
		pool, err := NewPoolWithOptions(context.Background(), cfg, options)
		if err != nil {
			t.Fatal(err)
		}
		want := options.MaxConns
		if want == 0 {
			want = 2
		}
		actual := pool.pool.Config()
		pool.Close()
		if actual.MaxConns != want || actual.MinConns != 0 {
			t.Fatal("sizing precedence not preserved")
		}
	}
}

func TestPoolStatsAreDetachedAndDoNotConnect(t *testing.T) {
	var empty Pool
	if empty.Stats() != (PoolStats{}) {
		t.Fatal("zero pool stats must be empty")
	}
	pool, err := NewPoolWithOptions(context.Background(), ConnectionConfig{Host: "127.0.0.1", Port: 1}, PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	stats := pool.Stats()
	if stats != (PoolStats{MaxConns: 1}) {
		t.Fatalf("stats must not acquire or connect: %+v", stats)
	}
	stats.MaxConns = 99
	if pool.Stats().MaxConns != 1 {
		t.Fatal("snapshot changed pool")
	}
	pool.Close()
	if pool.Stats().TotalConns != 0 {
		t.Fatal("closed pool still has connections")
	}
}

func TestE2EPoolSizingBoundsAcquisition(t *testing.T) {
	_, ctx := connectOrSkip(t)
	cfg := mdbTestConfig(t)
	cfg.ConnectionString = buildConnString(cfg) + " pool_max_conns=3 pool_min_conns=2"
	cfg.StatementTimeoutMillis = 1234
	pool, err := NewPoolWithOptions(ctx, cfg, PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if got := pool.pool.Config(); got.MinConns != 0 || got.MaxConns != 1 {
		t.Fatal("explicit sizing must override DSN")
	}
	lease, err := pool.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	held := pool.Stats()
	if held.MaxConns != 1 || held.TotalConns != 1 || held.AcquiredConns != 1 || held.IdleConns != 0 || held.AcquireCount != 1 {
		t.Fatalf("incorrect held connection snapshot: %+v", held)
	}
	blocked, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = pool.Query(blocked, "SELECT * FROM customers")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected acquisition deadline, got %v", err)
	}
	if pool.pool.Stat().TotalConns() != 1 {
		t.Fatal("maximum connection count exceeded")
	}
	failed := pool.Stats()
	if failed.CanceledAcquireCount != held.CanceledAcquireCount+1 || failed.AcquireCount != held.AcquireCount || failed.AcquireDuration != held.AcquireDuration {
		t.Fatalf("failed acquisition must not count as successful: %+v", failed)
	}
	lease.Release()
	released := pool.Stats()
	if released.AcquiredConns != 0 || released.IdleConns != 1 || held.AcquiredConns != 1 {
		t.Fatal("released connection or detached snapshot incorrect")
	}
	result, err := pool.Query(ctx, "SHOW statement_timeout")
	if err != nil || len(result.Rows) != 1 || result.Rows[0]["statement_timeout"] != "1234" {
		t.Fatalf("sized pool lost timeout initialization: %v %v", result, err)
	}
	if _, err := pool.Query(ctx, "SELECT * FROM customers"); err != nil {
		t.Fatal(err)
	}
	// Existing constructor must preserve DSN sizing; min=max is valid.
	legacy, err := NewPool(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if got := legacy.pool.Config(); got.MinConns != 2 || got.MaxConns != 3 {
		t.Fatal("NewPool behavior changed")
	}
	equal, err := NewPoolWithOptions(ctx, cfg, PoolOptions{MaxConns: 1, MinConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer equal.Close()
	if _, err := equal.Query(ctx, "SELECT * FROM customers"); err != nil {
		t.Fatal(err)
	}
}

func TestNewPoolRejectsInvalidConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Une chaîne de connexion clairement invalide doit échouer au parse.
	_, err := NewPool(ctx, ConnectionConfig{
		ConnectionString: "://not-a-valid-uri",
	})
	if err == nil {
		t.Fatal("expected NewPool to reject an invalid connection string")
	}
}

func TestE2EPoolConcurrentQueries(t *testing.T) {
	cfg := mdbTestConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := NewPool(ctx, cfg)
	if err != nil {
		t.Skipf("MiracleDB server not available on %s:%d: %v", cfg.Host, cfg.Port, err)
	}
	defer pool.Close()

	// Cleanup + skip si schéma absent.
	if _, err := pool.Exec(ctx, "DELETE FROM customers WHERE id LIKE 'mdb-pool-test-%'"); err != nil {
		t.Skipf("MiracleDB server doesn't have expected schema: %v", err)
	}
	t.Cleanup(func() {
		// Contexte dédié : `ctx` (10s) peut déjà être expiré quand le
		// cleanup tourne, ce qui laisserait des données de test en base.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM customers WHERE id LIKE 'mdb-pool-test-%'")
	})

	// 10 INSERT concurrents — le pool doit gérer l'accès parallèle.
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id := fmt.Sprintf("mdb-pool-test-%d", n)
			if _, err := pool.Exec(ctx,
				"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
				id, "FR", 20+n,
			); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent insert failed: %v", err)
	}

	// Filtre sur le préfixe propre au test (purgé en début de test) →
	// on attend exactement 10 rows. Filtrer sur country='FR' serait
	// pollué par d'éventuelles données préexistantes et masquerait un
	// INSERT concurrent raté.
	res, err := pool.Query(ctx,
		"SELECT * FROM customers WHERE id LIKE $1", "mdb-pool-test-%")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Rows) != 10 {
		t.Errorf("want exactly 10 rows, got %d", len(res.Rows))
	}
}

func TestE2EPoolScopedTransactions(t *testing.T) {
	_, ctx := connectOrSkip(t)
	cfg := mdbTestConfig(t)
	pool, err := NewPoolWithOptions(ctx, cfg, PoolOptions{MaxConns: 2})
	if err != nil {
		fixtureUnavailable(t, "MiracleDB pool unavailable: %v", err)
	}
	t.Cleanup(pool.Close)
	const prefix = "mdb-pool-tx-%"
	if _, err := pool.Exec(ctx, "DELETE FROM customers WHERE id LIKE $1", prefix); err != nil {
		fixtureUnavailable(t, "MiracleDB transaction fixture unavailable: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM customers WHERE id LIKE $1", prefix); err != nil {
			t.Errorf("transaction fixture cleanup failed: %v", err)
		}
	})

	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		if _, err := tx.Exec(ctx,
			"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
			"mdb-pool-tx-commit", "FR", 31,
		); err != nil {
			return err
		}
		inside, err := tx.Query(ctx, "SELECT id FROM customers WHERE id = $1", "mdb-pool-tx-commit")
		if err != nil || len(inside.Rows) != 1 {
			return fmt.Errorf("transaction cannot see own insert: rows=%v err=%w", inside, err)
		}
		outside, err := pool.Query(ctx, "SELECT id FROM customers WHERE id = $1", "mdb-pool-tx-commit")
		if err != nil || len(outside.Rows) != 0 {
			return fmt.Errorf("uncommitted insert visible outside: rows=%v err=%w", outside, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("commit transaction failed: %v", err)
	}
	committed, err := pool.Query(ctx, "SELECT id FROM customers WHERE id = $1", "mdb-pool-tx-commit")
	if err != nil || len(committed.Rows) != 1 {
		t.Fatalf("committed insert missing: rows=%v err=%v", committed, err)
	}

	rollbackMarker := errors.New("rollback marker")
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, err := tx.Exec(ctx,
			"INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
			"mdb-pool-tx-rollback", "FR", 32,
		)
		if err != nil {
			return err
		}
		return rollbackMarker
	})
	if err != rollbackMarker {
		t.Fatalf("rollback callback error not preserved: %v", err)
	}
	rolledBack, err := pool.Query(ctx, "SELECT id FROM customers WHERE id = $1", "mdb-pool-tx-rollback")
	if err != nil || len(rolledBack.Rows) != 0 {
		t.Fatalf("rollback insert survived: rows=%v err=%v", rolledBack, err)
	}

	var caught error
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, caught = tx.Query(ctx, "SELECT * FROM mdb_pool_tx_missing_entity")
		return nil
	})
	if caught == nil || err == nil || err != caught {
		t.Fatalf("caught SQL failure must force rollback: caught=%v returned=%v", caught, err)
	}
	if _, err := pool.Query(ctx, "SELECT id FROM customers WHERE id = $1", "mdb-pool-tx-commit"); err != nil {
		t.Fatalf("pool not reusable after failed transaction: %v", err)
	}
	if stats := pool.Stats(); stats.AcquiredConns != 0 || stats.TotalConns > 2 {
		t.Fatalf("transaction leaked or exceeded max2: %+v", stats)
	}
}
