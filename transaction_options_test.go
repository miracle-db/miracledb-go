package miracledb

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestTransactionOptionsBeginSQL(t *testing.T) {
	for _, tc := range []struct {
		options TransactionOptions
		want    string
	}{
		{TransactionOptions{}, "BEGIN"},
		{TransactionOptions{Isolation: ReadCommitted}, "BEGIN ISOLATION LEVEL READ COMMITTED"},
		{TransactionOptions{Isolation: RepeatableRead, Retries: 2}, "BEGIN ISOLATION LEVEL REPEATABLE READ"},
		{TransactionOptions{Isolation: Serializable, ReadOnly: true}, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"},
		{TransactionOptions{ReadOnly: true}, "BEGIN READ ONLY"},
	} {
		got, err := tc.options.beginSQL()
		if err != nil || got != tc.want {
			t.Errorf("%+v: got %q, %v; want %q", tc.options, got, err, tc.want)
		}
	}
}

func TestTransactionOptionsValidationDoesNotAcquire(t *testing.T) {
	for _, options := range []TransactionOptions{
		{Retries: -1},
		{Isolation: "serializable"}, // values are the constants, never free text
		{Isolation: "SERIALIZABLE; DROP TABLE x"},
		{Isolation: "READ UNCOMMITTED"},
	} {
		acquired := false
		p := &Pool{acquireTransaction: func(context.Context) (transactionLease, error) {
			acquired = true
			return nil, errors.New("unexpected acquisition")
		}}
		err := p.WithTransactionOptions(context.Background(), options, func(*Transaction) error { return nil })
		var mdbErr *Error
		if !errors.As(err, &mdbErr) || acquired {
			t.Errorf("%+v accepted: err=%v acquired=%v", options, err, acquired)
		}
	}
}

func TestWithTransactionOptionsSendsBegin(t *testing.T) {
	driver := &fakeTransactionDriver{}
	lease := &fakeTransactionLease{tx: driver}
	err := transactionTestPool(lease, nil).WithTransactionOptions(context.Background(),
		TransactionOptions{Isolation: Serializable, ReadOnly: true}, func(*Transaction) error { return nil })
	if err != nil || !reflect.DeepEqual(lease.begins, []string{"BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"}) {
		t.Fatalf("begin %v %v", lease.begins, err)
	}
	lease = &fakeTransactionLease{tx: &fakeTransactionDriver{}}
	if err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(*Transaction) error { return nil }); err != nil ||
		!reflect.DeepEqual(lease.begins, []string{"BEGIN"}) {
		t.Fatalf("default begin %v %v", lease.begins, err)
	}
}

func TestRetryBackoffBounds(t *testing.T) {
	maxRandom := func(n int64) int64 { return n - 1 }
	for attempt, want := range []time.Duration{
		10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond,
		80 * time.Millisecond, 160 * time.Millisecond, 200 * time.Millisecond, 200 * time.Millisecond,
	} {
		if got := retryBackoff(attempt, maxRandom); got != want {
			t.Errorf("attempt %d: ceiling %v, want %v", attempt, got, want)
		}
		if got := retryBackoff(attempt, func(int64) int64 { return 0 }); got != 0 {
			t.Errorf("attempt %d: floor %v", attempt, got)
		}
	}
	for _, attempt := range []int{40, 63, 64, 1000} { // no shift overflow
		if got := retryBackoff(attempt, maxRandom); got != 200*time.Millisecond {
			t.Errorf("attempt %d: %v", attempt, got)
		}
	}
	for i := 0; i < 1000; i++ {
		attempt := i % 8
		ceiling := 10 * time.Millisecond << attempt
		if ceiling > 200*time.Millisecond {
			ceiling = 200 * time.Millisecond
		}
		if got := retryBackoff(attempt, rand.Int63n); got < 0 || got > ceiling {
			t.Fatalf("attempt %d: %v outside [0, %v]", attempt, got, ceiling)
		}
	}
}

func TestWaitTransactionRetryHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	started := time.Now()
	if err := waitTransactionRetry(ctx, time.Hour); !errors.Is(err, context.Canceled) || time.Since(started) > 5*time.Second {
		t.Fatalf("wait not interrupted: %v after %v", err, time.Since(started))
	}
	if err := waitTransactionRetry(context.Background(), time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

// retryTestPool hands out a fresh lease per attempt, built by next.
func retryTestPool(next func(attempt int) *fakeTransactionLease) (*Pool, *[]*fakeTransactionLease) {
	var leases []*fakeTransactionLease
	return &Pool{acquireTransaction: func(context.Context) (transactionLease, error) {
		lease := next(len(leases))
		leases = append(leases, lease)
		return lease, nil
	}}, &leases
}

func TestWithTransactionOptionsRetriesSerializationFailures(t *testing.T) {
	t.Run("commit 40001 then success", func(t *testing.T) {
		pool, leases := retryTestPool(func(attempt int) *fakeTransactionLease {
			driver := &fakeTransactionDriver{}
			if attempt == 0 {
				driver.commitErr = &pgconn.PgError{Code: "40001", Message: "conflict"}
			}
			return &fakeTransactionLease{tx: driver}
		})
		runs := 0
		err := pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 2}, func(tx *Transaction) error {
			runs++
			_, err := tx.Exec(context.Background(), "UPDATE t SET v = v + 1")
			return err
		})
		if err != nil || runs != 2 || len(*leases) != 2 || (*leases)[1].tx.commits != 1 || (*leases)[0].discards != 1 {
			t.Fatalf("err=%v runs=%d leases=%d", err, runs, len(*leases))
		}
	})
	t.Run("statement 40P01 rolled back then retried", func(t *testing.T) {
		pool, leases := retryTestPool(func(attempt int) *fakeTransactionLease {
			driver := &fakeTransactionDriver{}
			if attempt == 0 {
				driver.execErr = &pgconn.PgError{Code: "40P01"}
			}
			return &fakeTransactionLease{tx: driver}
		})
		runs := 0
		err := pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 1}, func(tx *Transaction) error {
			runs++
			_, err := tx.Exec(context.Background(), "UPDATE t SET v = 1")
			return err
		})
		first := (*leases)[0].tx
		if err != nil || runs != 2 || first.rollbacks != 1 || first.commits != 0 {
			t.Fatalf("err=%v runs=%d first=%+v", err, runs, first)
		}
	})
	t.Run("swallowed 40001 is retried", func(t *testing.T) {
		pool, _ := retryTestPool(func(attempt int) *fakeTransactionLease {
			driver := &fakeTransactionDriver{}
			if attempt == 0 {
				driver.execErr = &pgconn.PgError{Code: "40001"}
			}
			return &fakeTransactionLease{tx: driver}
		})
		runs := 0
		err := pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 1}, func(tx *Transaction) error {
			runs++
			_, _ = tx.Exec(context.Background(), "UPDATE t SET v = 1")
			return nil
		})
		if err != nil || runs != 2 {
			t.Fatalf("err=%v runs=%d", err, runs)
		}
	})
	t.Run("exhausted retries report the last error", func(t *testing.T) {
		pool, _ := retryTestPool(func(int) *fakeTransactionLease {
			return &fakeTransactionLease{tx: &fakeTransactionDriver{commitErr: &pgconn.PgError{Code: "40001"}}}
		})
		runs := 0
		err := pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 2}, func(*Transaction) error { runs++; return nil })
		var mdbErr *Error
		if !errors.As(err, &mdbErr) || mdbErr.Code != "40001" || runs != 3 {
			t.Fatalf("err=%v runs=%d", err, runs)
		}
	})
	t.Run("retries zero reports 40001", func(t *testing.T) {
		pool, _ := retryTestPool(func(int) *fakeTransactionLease {
			return &fakeTransactionLease{tx: &fakeTransactionDriver{commitErr: &pgconn.PgError{Code: "40001"}}}
		})
		runs := 0
		err := pool.WithTransaction(context.Background(), func(*Transaction) error { runs++; return nil })
		var mdbErr *Error
		if !errors.As(err, &mdbErr) || mdbErr.Code != "40001" || runs != 1 {
			t.Fatalf("err=%v runs=%d", err, runs)
		}
	})
}

func TestWithTransactionOptionsNeverRetries(t *testing.T) {
	appErr := errors.New("application")
	for _, tc := range []struct {
		name   string
		driver func() *fakeTransactionDriver
		fn     func(*Transaction) error
	}{
		{"unique violation", func() *fakeTransactionDriver {
			return &fakeTransactionDriver{execErr: &pgconn.PgError{Code: "23505"}}
		}, func(tx *Transaction) error { _, err := tx.Exec(context.Background(), "INSERT"); return err }},
		{"uncertain commit", func() *fakeTransactionDriver {
			return &fakeTransactionDriver{commitErr: errors.New("connection reset by peer")}
		}, func(*Transaction) error { return nil }},
		{"callback error that is not a database error", func() *fakeTransactionDriver {
			return &fakeTransactionDriver{execErr: &pgconn.PgError{Code: "40001"}}
		}, func(tx *Transaction) error { _, _ = tx.Exec(context.Background(), "UPDATE"); return appErr }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, leases := retryTestPool(func(int) *fakeTransactionLease { return &fakeTransactionLease{tx: tc.driver()} })
			runs := 0
			err := pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 3}, func(tx *Transaction) error {
				runs++
				return tc.fn(tx)
			})
			if err == nil || runs != 1 || len(*leases) != 1 {
				t.Fatalf("retried: err=%v runs=%d", err, runs)
			}
		})
	}
	t.Run("panic", func(t *testing.T) {
		pool, leases := retryTestPool(func(int) *fakeTransactionLease { return &fakeTransactionLease{tx: &fakeTransactionDriver{}} })
		defer func() {
			if recover() == nil || len(*leases) != 1 {
				t.Fatalf("panic retried or lost: %d", len(*leases))
			}
		}()
		_ = pool.WithTransactionOptions(context.Background(), TransactionOptions{Retries: 3}, func(*Transaction) error { panic("boom") })
	})
}

func TestWithTransactionOptionsCancellationStopsRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, leases := retryTestPool(func(int) *fakeTransactionLease {
		// The context ends while the attempt commits with 40001: the wait
		// before the next attempt must stop instead of starting another one.
		return &fakeTransactionLease{tx: &fakeTransactionDriver{
			commitErr: &pgconn.PgError{Code: "40001"}, onCommit: cancel,
		}}
	})
	runs := 0
	err := pool.WithTransactionOptions(ctx, TransactionOptions{Retries: 100}, func(*Transaction) error { runs++; return nil })
	if !errors.Is(err, context.Canceled) || runs != 1 || len(*leases) != 1 || !strings.Contains(err.Error(), "40001") {
		t.Fatalf("err=%v runs=%d", err, runs)
	}
}

func TestSavepointStatements(t *testing.T) {
	t.Run("nested release in order", func(t *testing.T) {
		driver := &fakeTransactionDriver{}
		lease := &fakeTransactionLease{tx: driver}
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			return tx.Savepoint(context.Background(), func(tx *Transaction) error {
				if err := tx.Savepoint(context.Background(), func(*Transaction) error { return nil }); err != nil {
					return err
				}
				return tx.Savepoint(context.Background(), func(*Transaction) error { return nil })
			})
		})
		want := []string{"SAVEPOINT sp_1", "SAVEPOINT sp_2", "RELEASE SAVEPOINT sp_2",
			"SAVEPOINT sp_3", "RELEASE SAVEPOINT sp_3", "RELEASE SAVEPOINT sp_1"}
		if err != nil || !reflect.DeepEqual(driver.execSQL, want) || driver.commits != 1 {
			t.Fatalf("err=%v sql=%v commits=%d", err, driver.execSQL, driver.commits)
		}
	})
	t.Run("failure rolls back, releases and returns the error unchanged", func(t *testing.T) {
		driver := &fakeTransactionDriver{}
		lease := &fakeTransactionLease{tx: driver}
		callbackErr := errors.New("callback")
		var got error
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			got = tx.Savepoint(context.Background(), func(*Transaction) error { return callbackErr })
			_, err := tx.Exec(context.Background(), "UPDATE after")
			return err
		})
		want := []string{"SAVEPOINT sp_1", "ROLLBACK TO SAVEPOINT sp_1", "RELEASE SAVEPOINT sp_1", "UPDATE after"}
		if err != nil || got != callbackErr || !reflect.DeepEqual(driver.execSQL, want) || driver.commits != 1 {
			t.Fatalf("err=%v got=%v sql=%v commits=%d", err, got, driver.execSQL, driver.commits)
		}
	})
	t.Run("failed statement inside a rolled back savepoint does not block commit", func(t *testing.T) {
		unique := &pgconn.PgError{Code: "23505"}
		driver := &fakeTransactionDriver{execErrFor: func(sql string) error {
			if sql == "INSERT dup" {
				return unique
			}
			return nil
		}}
		lease := &fakeTransactionLease{tx: driver}
		var swallowedErr error
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			err := tx.Savepoint(context.Background(), func(tx *Transaction) error {
				_, err := tx.Exec(context.Background(), "INSERT dup")
				return err
			})
			var mdbErr *Error
			if !errors.As(err, &mdbErr) || mdbErr.Code != "23505" {
				t.Errorf("savepoint error %v", err)
			}
			// fn returning nil after swallowing a failure is still rolled back.
			swallowedErr = tx.Savepoint(context.Background(), func(tx *Transaction) error {
				_, _ = tx.Exec(context.Background(), "INSERT dup")
				return nil
			})
			return nil
		})
		if err != nil || driver.commits != 1 || driver.rollbacks != 0 || !errors.Is(swallowedErr, unique) {
			t.Fatalf("err=%v swallowed=%v driver=%+v", err, swallowedErr, driver)
		}
	})
	t.Run("caught inner failure does not fail the outer savepoint", func(t *testing.T) {
		unique := &pgconn.PgError{Code: "23505"}
		driver := &fakeTransactionDriver{execErrFor: func(sql string) error {
			if sql == "INSERT dup" {
				return unique
			}
			return nil
		}}
		lease := &fakeTransactionLease{tx: driver}
		var innerErr, outerErr error
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			outerErr = tx.Savepoint(context.Background(), func(tx *Transaction) error {
				innerErr = tx.Savepoint(context.Background(), func(tx *Transaction) error {
					_, err := tx.Exec(context.Background(), "INSERT dup")
					return err
				})
				_, err := tx.Exec(context.Background(), "INSERT good")
				return err
			})
			return nil
		})
		want := []string{"SAVEPOINT sp_1", "SAVEPOINT sp_2", "INSERT dup", "ROLLBACK TO SAVEPOINT sp_2",
			"RELEASE SAVEPOINT sp_2", "INSERT good", "RELEASE SAVEPOINT sp_1"}
		if !errors.Is(innerErr, unique) || outerErr != nil || err != nil || driver.commits != 1 || driver.rollbacks != 0 ||
			!reflect.DeepEqual(driver.execSQL, want) {
			t.Fatalf("inner=%v outer=%v err=%v sql=%v driver=%+v", innerErr, outerErr, err, driver.execSQL, driver)
		}
	})
	t.Run("failed rollback to savepoint makes the transaction roll back", func(t *testing.T) {
		driver := &fakeTransactionDriver{execErrFor: func(sql string) error {
			if strings.HasPrefix(sql, "ROLLBACK TO") {
				return errors.New("connection lost")
			}
			return nil
		}}
		lease := &fakeTransactionLease{tx: driver}
		callbackErr := errors.New("callback")
		var got, after error
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			got = tx.Savepoint(context.Background(), func(*Transaction) error { return callbackErr })
			_, after = tx.Exec(context.Background(), "UPDATE after")
			return nil
		})
		if got != callbackErr || after == nil || err == nil || driver.commits != 0 || driver.rollbacks != 1 {
			t.Fatalf("got=%v after=%v err=%v driver=%+v", got, after, err, driver)
		}
	})
	t.Run("panic poisons the transaction", func(t *testing.T) {
		driver := &fakeTransactionDriver{}
		lease := &fakeTransactionLease{tx: driver}
		err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			func() {
				defer func() { _ = recover() }()
				_ = tx.Savepoint(context.Background(), func(*Transaction) error { panic("boom") })
			}()
			return nil
		})
		if err == nil || driver.commits != 0 || driver.rollbacks != 1 {
			t.Fatalf("recovered panic committed: err=%v driver=%+v", err, driver)
		}
	})
	t.Run("raw savepoint SQL stays refused", func(t *testing.T) {
		driver := &fakeTransactionDriver{}
		lease := &fakeTransactionLease{tx: driver}
		_ = transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			for _, sql := range []string{"SAVEPOINT x", "RELEASE SAVEPOINT x", "ROLLBACK TO SAVEPOINT x", "COMMIT"} {
				if _, err := tx.Exec(context.Background(), sql); err == nil {
					t.Errorf("%s accepted", sql)
				}
			}
			return tx.Savepoint(context.Background(), func(*Transaction) error { return nil })
		})
		if !reflect.DeepEqual(driver.execSQL, []string{"SAVEPOINT sp_1", "RELEASE SAVEPOINT sp_1"}) {
			t.Fatalf("sql %v", driver.execSQL)
		}
	})
	t.Run("expired handle and nil arguments", func(t *testing.T) {
		driver := &fakeTransactionDriver{}
		lease := &fakeTransactionLease{tx: driver}
		var escaped *Transaction
		_ = transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
			escaped = tx
			if tx.Savepoint(context.Background(), nil) == nil {
				t.Error("nil savepoint callback accepted")
			}
			return nil
		})
		if err := escaped.Savepoint(context.Background(), func(*Transaction) error { return nil }); err == nil || driver.execs != 0 {
			t.Fatalf("expired handle opened a savepoint: %v", err)
		}
	})
}
