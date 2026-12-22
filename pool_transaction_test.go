package miracledb

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeTransactionLease struct {
	tx                 *fakeTransactionDriver
	beginErr           error
	releases, discards int
	begins             []string
}

func (l *fakeTransactionLease) Begin(_ context.Context, beginSQL string) (transactionDriver, error) {
	l.begins = append(l.begins, beginSQL)
	return l.tx, l.beginErr
}
func (l *fakeTransactionLease) Release()                { l.releases++ }
func (l *fakeTransactionLease) Discard(context.Context) { l.discards++ }

type fakeTransactionDriver struct {
	mu                     sync.Mutex
	execErr, queryErr      error
	commitErr, rollbackErr error
	execs, queries         int
	commits, rollbacks     int
	rollbackContextErr     error
	rows                   pgx.Rows
	// execSQL records every Exec; execErrFor fails the matching statement.
	execSQL    []string
	execErrFor func(sql string) error
	onCommit   func()
}

func (d *fakeTransactionDriver) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.execs++
	d.execSQL = append(d.execSQL, sql)
	if d.execErrFor != nil {
		if err := d.execErrFor(sql); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	return pgconn.NewCommandTag("UPDATE 2"), d.execErr
}
func (d *fakeTransactionDriver) Query(context.Context, string, ...any) (pgx.Rows, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queries++
	return d.rows, d.queryErr
}
func (d *fakeTransactionDriver) Commit(context.Context) error {
	d.commits++
	if d.onCommit != nil {
		d.onCommit()
	}
	return d.commitErr
}
func (d *fakeTransactionDriver) Rollback(ctx context.Context) error {
	d.rollbacks++
	d.rollbackContextErr = ctx.Err()
	return d.rollbackErr
}

type fakeRows struct {
	values [][]any
	index  int
	err    error
	closed bool
}

func (r *fakeRows) Close()                        { r.closed = true }
func (r *fakeRows) Err() error                    { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag { return pgconn.NewCommandTag("SELECT 1") }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription {
	return []pgconn.FieldDescription{{Name: "value", DataTypeOID: 25}}
}
func (r *fakeRows) Next() bool {
	if r.index >= len(r.values) {
		r.closed = true
		return false
	}
	r.index++
	return true
}
func (r *fakeRows) Scan(...any) error      { return errors.New("unused") }
func (r *fakeRows) Values() ([]any, error) { return r.values[r.index-1], nil }
func (r *fakeRows) RawValues() [][]byte    { return nil }
func (r *fakeRows) Conn() *pgx.Conn        { return nil }

func transactionTestPool(lease *fakeTransactionLease, acquireErr error) *Pool {
	return &Pool{acquireTransaction: func(context.Context) (transactionLease, error) {
		return lease, acquireErr
	}}
}

func TestPoolWithTransactionSuccessAndQuery(t *testing.T) {
	rows := &fakeRows{values: [][]any{{"ok"}}}
	driver := &fakeTransactionDriver{rows: rows}
	lease := &fakeTransactionLease{tx: driver}
	err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
		result, err := tx.Query(context.Background(), "SELECT value")
		if err != nil || len(result.Rows) != 1 || result.Rows[0]["value"] != "ok" {
			t.Fatalf("unexpected query result: %+v, %v", result, err)
		}
		result, err = tx.Exec(context.Background(), "UPDATE values")
		if err != nil || result.Command != "UPDATE" || result.RowCount != 2 {
			t.Fatalf("unexpected exec result: %+v, %v", result, err)
		}
		return nil
	})
	if err != nil || driver.commits != 1 || driver.rollbacks != 0 || lease.releases != 1 || lease.discards != 0 || !rows.closed {
		t.Fatalf("incorrect success cleanup: err=%v driver=%+v lease=%+v", err, driver, lease)
	}
}

func TestPoolWithTransactionGoexitRollsBack(t *testing.T) {
	driver := &fakeTransactionDriver{}
	lease := &fakeTransactionLease{tx: driver}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = transactionTestPool(lease, nil).WithTransaction(context.Background(), func(*Transaction) error {
			runtime.Goexit()
			return nil
		})
	}()
	<-done
	if driver.commits != 0 || driver.rollbacks != 1 || lease.releases != 1 {
		t.Fatalf("abandoned callback must roll back: driver=%+v lease=%+v", driver, lease)
	}
}

func TestPoolWithTransactionInvalidInputDoesNotAcquire(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		fn   func(*Transaction) error
	}{
		{"nil context", nil, func(*Transaction) error { return nil }},
		{"nil callback", context.Background(), nil},
		{"cancelled context", ctx, func(*Transaction) error { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acquired := false
			p := &Pool{acquireTransaction: func(context.Context) (transactionLease, error) {
				acquired = true
				return nil, errors.New("unexpected acquisition")
			}}
			if err := p.WithTransaction(tc.ctx, tc.fn); err == nil || acquired {
				t.Fatalf("invalid input acquired connection: err=%v acquired=%v", err, acquired)
			}
		})
	}
}

func TestPoolWithTransactionAcquireAndBeginErrors(t *testing.T) {
	acquireErr := errors.New("acquire")
	if err := transactionTestPool(nil, acquireErr).WithTransaction(context.Background(), func(*Transaction) error { return nil }); !errors.Is(err, acquireErr) {
		t.Fatalf("acquisition error lost: %v", err)
	}
	beginErr := errors.New("begin")
	lease := &fakeTransactionLease{beginErr: beginErr}
	if err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(*Transaction) error { return nil }); !errors.Is(err, beginErr) {
		t.Fatalf("begin error lost: %v", err)
	}
	if lease.releases != 0 || lease.discards != 1 {
		t.Fatalf("uncertain begin cleanup must discard exactly once: %+v", lease)
	}
}

func TestPoolWithTransactionRollbackPreservesCallbackError(t *testing.T) {
	callbackErr := errors.New("callback")
	rollbackErr := errors.New("rollback")
	driver := &fakeTransactionDriver{rollbackErr: rollbackErr}
	lease := &fakeTransactionLease{tx: driver}
	err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(*Transaction) error { return callbackErr })
	if err != callbackErr || driver.rollbacks != 1 || driver.commits != 0 || lease.releases != 0 || lease.discards != 1 {
		t.Fatalf("callback error or uncertain cleanup lost: err=%v driver=%+v lease=%+v", err, driver, lease)
	}
}

func TestPoolWithTransactionCancellationUsesIndependentRollbackContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	driver := &fakeTransactionDriver{}
	lease := &fakeTransactionLease{tx: driver}
	err := transactionTestPool(lease, nil).WithTransaction(ctx, func(*Transaction) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || driver.rollbacks != 1 || driver.rollbackContextErr != nil || lease.releases != 1 {
		t.Fatalf("cancellation cleanup incorrect: err=%v driver=%+v lease=%+v", err, driver, lease)
	}
}

func TestPoolWithTransactionPanicRollsBackAndRepanicsValue(t *testing.T) {
	driver := &fakeTransactionDriver{}
	lease := &fakeTransactionLease{tx: driver}
	value := &struct{ message string }{"boom"}
	defer func() {
		if recovered := recover(); recovered != value || driver.rollbacks != 1 || lease.releases != 1 {
			t.Fatalf("panic not preserved or cleanup incorrect: %v %+v %+v", recovered, driver, lease)
		}
	}()
	_ = transactionTestPool(lease, nil).WithTransaction(context.Background(), func(*Transaction) error { panic(value) })
}

func TestPoolWithTransactionSwallowedQueryFailureRollsBack(t *testing.T) {
	queryErr := errors.New("sql failed")
	driver := &fakeTransactionDriver{queryErr: queryErr}
	lease := &fakeTransactionLease{tx: driver}
	err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error {
		_, _ = tx.Query(context.Background(), "bad sql")
		return nil
	})
	if !errors.Is(err, queryErr) || driver.rollbacks != 1 || driver.commits != 0 || lease.releases != 1 {
		t.Fatalf("swallowed error not detected: err=%v driver=%+v lease=%+v", err, driver, lease)
	}
}

func TestPoolWithTransactionCommitErrorsAndExpiredHandle(t *testing.T) {
	for _, tc := range []struct {
		name             string
		err              error
		release, discard int
	}{
		{"commit rollback", pgx.ErrTxCommitRollback, 1, 0},
		{"uncertain commit", errors.New("network"), 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			driver := &fakeTransactionDriver{commitErr: tc.err}
			lease := &fakeTransactionLease{tx: driver}
			var escaped *Transaction
			err := transactionTestPool(lease, nil).WithTransaction(context.Background(), func(tx *Transaction) error { escaped = tx; return nil })
			if !errors.Is(err, tc.err) || lease.releases != tc.release || lease.discards != tc.discard {
				t.Fatalf("commit cleanup incorrect: %v %+v", err, lease)
			}
			if _, expiredErr := escaped.Exec(context.Background(), "UPDATE"); expiredErr == nil || driver.execs != 0 {
				t.Fatalf("escaped handle executed: %v", expiredErr)
			}
		})
	}
}

func TestPoolWithTransactionWaitsForEscapedInFlightQuery(t *testing.T) {
	driver := &fakeTransactionDriver{}
	lease := &fakeTransactionLease{tx: driver}
	started := make(chan struct{})
	releaseQuery := make(chan struct{})
	driverHook := &blockingTransactionDriver{fakeTransactionDriver: driver, started: started, release: releaseQuery}
	lease.tx = nil
	pool := &Pool{acquireTransaction: func(context.Context) (transactionLease, error) {
		return &driverLease{driver: driverHook, lease: lease}, nil
	}}
	done := make(chan error, 1)
	handle := make(chan *Transaction, 1)
	go func() {
		done <- pool.WithTransaction(context.Background(), func(tx *Transaction) error {
			handle <- tx
			go tx.Exec(context.Background(), "UPDATE")
			<-started
			return nil
		})
	}()
	tx := <-handle
	deadline := time.After(time.Second)
	for !tx.closing.Load() {
		select {
		case <-deadline:
			close(releaseQuery)
			<-done
			t.Fatal("callback expiration not published while query is in flight")
		default:
			runtime.Gosched()
		}
	}
	select {
	case <-done:
		t.Fatal("transaction finalized before in-flight query")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseQuery)
	if err := <-done; err != nil || driver.commits != 1 || lease.releases != 1 {
		t.Fatalf("in-flight synchronization failed: %v %+v %+v", err, driver, lease)
	}
}

func TestPoolWithTransactionRejectsClosingHandle(t *testing.T) {
	driver := &fakeTransactionDriver{}
	tx := &Transaction{driver: driver, active: true}
	tx.closing.Store(true)
	if _, err := tx.Exec(context.Background(), "UPDATE"); err == nil {
		t.Fatal("closing handle accepted Exec")
	}
	if _, err := tx.Query(context.Background(), "SELECT"); err == nil {
		t.Fatal("closing handle accepted Query")
	}
	if driver.execs != 0 || driver.queries != 0 {
		t.Fatal("closing handle reached driver")
	}
}

type blockingTransactionDriver struct {
	*fakeTransactionDriver
	started chan struct{}
	release chan struct{}
}

func (d *blockingTransactionDriver) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	close(d.started)
	<-d.release
	return d.fakeTransactionDriver.Exec(ctx, sql, args...)
}

type driverLease struct {
	driver transactionDriver
	lease  *fakeTransactionLease
}

func (l *driverLease) Begin(context.Context, string) (transactionDriver, error) { return l.driver, nil }
func (l *driverLease) Release()                                                 { l.lease.Release() }
func (l *driverLease) Discard(ctx context.Context)                              { l.lease.Discard(ctx) }
