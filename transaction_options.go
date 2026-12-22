package miracledb

// Managed transaction options, savepoints and retry, per the SDK
// transaction contract (docs/guide/sdk-transactions.md): the SDK writes BEGIN
// from validated options, owns SAVEPOINT / RELEASE / ROLLBACK TO statements,
// and reruns the callback on 40001 / 40P01 with a jittered backoff.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// IsolationLevel is the isolation requested by TransactionOptions. The zero
// value keeps the server default. Every level reads one snapshot for the
// whole transaction: ReadCommitted behaves like, and reports itself as,
// RepeatableRead.
type IsolationLevel string

const (
	// IsolationDefault leaves the isolation to the server (plain BEGIN).
	IsolationDefault IsolationLevel = ""
	// ReadCommitted sends BEGIN ISOLATION LEVEL READ COMMITTED.
	ReadCommitted IsolationLevel = "READ COMMITTED"
	// RepeatableRead sends BEGIN ISOLATION LEVEL REPEATABLE READ.
	RepeatableRead IsolationLevel = "REPEATABLE READ"
	// Serializable sends BEGIN ISOLATION LEVEL SERIALIZABLE.
	Serializable IsolationLevel = "SERIALIZABLE"
)

// TransactionOptions configures Pool.WithTransactionOptions. The zero value
// is a plain BEGIN without retry.
type TransactionOptions struct {
	// Isolation adds ISOLATION LEVEL to BEGIN. Only the IsolationLevel
	// constants are accepted; the value is never interpolated as SQL.
	Isolation IsolationLevel
	// ReadOnly adds READ ONLY to BEGIN: writes then fail with SQLSTATE 25006.
	ReadOnly bool
	// Retries is the number of extra attempts (>= 0) after an attempt fails
	// with SQLSTATE 40001 or 40P01. The whole callback runs again in a new
	// transaction, so it must have no side effects outside the database
	// (no e-mail, HTTP call or in-memory state that a second run would
	// duplicate). A COMMIT whose outcome is unknown is never retried.
	Retries int
}

const (
	retryBackoffBase = 10 * time.Millisecond
	retryBackoffMax  = 200 * time.Millisecond
)

// beginSQL validates the options and returns the BEGIN statement they mean.
func (o TransactionOptions) beginSQL() (string, error) {
	if o.Retries < 0 {
		return "", &Error{Message: "transaction Retries must be nonnegative"}
	}
	sql := "BEGIN"
	switch o.Isolation {
	case IsolationDefault:
	case ReadCommitted, RepeatableRead, Serializable:
		sql += " ISOLATION LEVEL " + string(o.Isolation)
	default:
		return "", &Error{Message: "transaction Isolation must be ReadCommitted, RepeatableRead or Serializable"}
	}
	if o.ReadOnly {
		sql += " READ ONLY"
	}
	return sql, nil
}

// isRetryableTransactionError reports a database error whose transaction
// left nothing written and may run again from the start.
func isRetryableTransactionError(err error) bool {
	var mdbErr *Error
	if !errors.As(err, &mdbErr) {
		return false
	}
	return mdbErr.Code == "40001" || mdbErr.Code == "40P01"
}

// retryBackoff returns the wait before the retry following failed attempt
// (0-based): full jitter in [0, min(200 ms, 10 ms × 2^attempt)]. random is
// rand.Int63n (a seam for tests).
func retryBackoff(attempt int, random func(int64) int64) time.Duration {
	ceiling := retryBackoffMax
	if attempt < 5 { // 10 ms << 5 = 320 ms is already above the cap.
		if d := retryBackoffBase << attempt; d < ceiling {
			ceiling = d
		}
	}
	return time.Duration(random(int64(ceiling) + 1))
}

// waitTransactionRetry sleeps for d unless ctx ends first.
func waitTransactionRetry(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Savepoint runs fn inside a savepoint of this transaction. The SDK sends
// SAVEPOINT sp_<n> (n counts the savepoints of the transaction, so nested
// calls get distinct names), then runs fn with the same handle; fn may nest
// further savepoints.
//
// When fn returns nil and none of its statements failed, the savepoint is
// released (RELEASE SAVEPOINT). Otherwise the SDK sends ROLLBACK TO SAVEPOINT
// then RELEASE SAVEPOINT and returns fn's error unchanged (or, when fn
// returned nil, the first statement error it swallowed). What fn wrote is
// undone, the transaction stays usable and a failed statement inside the
// savepoint no longer prevents COMMIT. If the rollback to the savepoint
// itself fails, the transaction becomes unusable and will roll back; fn's
// error is still the one returned. A panic in fn makes the transaction roll
// back.
func (tx *Transaction) Savepoint(ctx context.Context, fn func(*Transaction) error) (err error) {
	if ctx == nil {
		return &Error{Message: "savepoint context must not be nil"}
	}
	if fn == nil {
		return &Error{Message: "savepoint callback must not be nil"}
	}
	tx.mu.Lock()
	if err := tx.usable(); err != nil {
		tx.mu.Unlock()
		return err
	}
	tx.savepoints++
	name := "sp_" + strconv.Itoa(tx.savepoints)
	failureBefore, failuresBefore, lastFailureBefore := tx.failure, tx.failures, tx.lastFailure
	execErr := tx.execControl(ctx, "SAVEPOINT "+name, "creating savepoint")
	if execErr != nil {
		err := tx.remember(execErr)
		tx.mu.Unlock()
		return err
	}
	tx.mu.Unlock()

	returned := false
	defer func() {
		if returned {
			return
		}
		// Panic or Goexit: do not touch the connection here; poison the
		// transaction so it cannot commit, even if the caller recovers.
		tx.mu.Lock()
		if tx.unusable == nil {
			tx.unusable = &Error{Message: fmt.Sprintf("savepoint %s abandoned by a panic", name)}
		}
		tx.mu.Unlock()
	}()
	fnErr := fn(tx)
	returned = true

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closing.Load() || !tx.active {
		if fnErr != nil {
			return fnErr
		}
		return &Error{Message: "transaction handle expired"}
	}
	if tx.unusable != nil {
		if fnErr != nil {
			return fnErr
		}
		return tx.usable()
	}
	if fnErr == nil && tx.failures == failuresBefore {
		if execErr := tx.execControl(ctx, "RELEASE SAVEPOINT "+name, "releasing savepoint"); execErr != nil {
			return tx.remember(execErr)
		}
		return nil
	}
	reported := fnErr
	if reported == nil {
		reported = tx.lastFailure
	}
	// Cleanup must run even when ctx is the reason fn failed.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), transactionCleanupTimeout)
	defer cancel()
	if execErr := tx.execControl(cleanupCtx, "ROLLBACK TO SAVEPOINT "+name, "rolling back to savepoint"); execErr != nil {
		tx.unusable = execErr
		return reported
	}
	// Failures since the savepoint were undone with it.
	tx.failure, tx.failures, tx.lastFailure = failureBefore, failuresBefore, lastFailureBefore
	if execErr := tx.execControl(cleanupCtx, "RELEASE SAVEPOINT "+name, "releasing savepoint"); execErr != nil {
		tx.unusable = execErr
	}
	return reported
}
