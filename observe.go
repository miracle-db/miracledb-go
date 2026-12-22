package miracledb

// Query observability: an observer registered with WithQueryObserver
// receives one QueryEvent per statement the SDK sends, after the statement
// completed or failed. See docs/guide/sdk-observability.md.

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// QueryKind tells which SDK path sent a statement.
type QueryKind string

const (
	// QueryKindQuery is every plain call: Query and Exec on a Client, Pool
	// or Transaction (including the SQL the SDK builds for Notify, schema
	// discovery and the session guardrail setters), and the LISTEN/UNLISTEN
	// of Listen and Unlisten.
	QueryKindQuery QueryKind = "query"
	// QueryKindExecute is PreparedStatement.Execute only.
	QueryKindExecute QueryKind = "execute"
	// QueryKindStream is QueryEach and PreparedStatement.ExecuteEach.
	QueryKindStream QueryKind = "stream"
	// QueryKindCopy is CopyFrom and CopyTo.
	QueryKindCopy QueryKind = "copy"
	// QueryKindTransaction is the BEGIN, COMMIT, ROLLBACK and SAVEPOINT
	// statements sent by WithTransaction, WithTransactionOptions and
	// Transaction.Savepoint.
	QueryKindTransaction QueryKind = "transaction"
)

// QueryEvent describes one statement sent by the SDK.
type QueryEvent struct {
	// SQL is the statement text as sent, with its placeholders ($1, $2…).
	// Bound parameter values are never part of the event.
	SQL string
	// ParamCount is the number of bound parameters.
	ParamCount int
	// StartTime is the wall-clock time the statement was sent.
	StartTime time.Time
	// DurationMs is the wall time in milliseconds from sending the
	// statement to receiving its result completely. For QueryEach,
	// ExecuteEach and CopyTo it runs until the stream ends and includes the
	// time spent in the visit callback; for CopyFrom it includes reading
	// the CopySource.
	DurationMs float64
	// RowCount is the number of rows returned or affected, or -1 when it
	// is unknown: the statement failed, or its command reports no count
	// (CREATE, SET, BEGIN…).
	RowCount int64
	// Err is nil on success, else the error the call returned (an *Error,
	// with its SQLSTATE in Code for server errors). A client-side error
	// whose text would contain a bound parameter value is replaced by an
	// *Error with a redacted message.
	Err error
	// Kind is the SDK path that sent the statement.
	Kind QueryKind
	// InTransaction is true for every statement sent through a
	// *Transaction, including the BEGIN, COMMIT, ROLLBACK and SAVEPOINT
	// statements of the transaction helpers.
	InTransaction bool
}

// Option configures a Client or a Pool at creation.
type Option func(*clientOptions)

type clientOptions struct {
	observer queryObserver
}

func collectOptions(opts []Option) clientOptions {
	var out clientOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

// WithQueryObserver registers fn to receive one QueryEvent per statement,
// after the statement completed or failed. On a Pool it covers every
// statement of every pooled connection, transactions included.
//
// fn runs synchronously on the calling goroutine before the call returns:
// a slow observer slows every query. On a Pool it can run on several
// goroutines at once and must be safe for concurrent use. A pool call's
// event (and the COMMIT or ROLLBACK of a transaction helper) is emitted after
// the connection is back in the pool, so fn may use the same pool; BEGIN and
// the statements inside a transaction are emitted while it is held. A panic in fn is
// recovered and discarded: the query result and the connection are not
// affected. The LISTEN and UNLISTEN sent by Listen and Unlisten are reported
// with Kind QueryKindQuery (closing the last subscription closes the
// notification connection and sends no UNLISTEN). Statements not reported:
// Ping, the connection setup (SET statement_timeout) and Prepare. A
// transaction retried by
// WithTransactionOptions reports every attempt. Without an observer no
// timing is taken and no event is built. A nil fn registers nothing.
func WithQueryObserver(fn func(QueryEvent)) Option {
	return func(o *clientOptions) { o.observer = fn }
}

type queryObserver func(QueryEvent)

// rowCountKnown reports whether a command verb carries a row count.
func rowCountKnown(command string) bool {
	switch command {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "FETCH", "MOVE":
		return true
	}
	return false
}

// finishResult emits the event of a call returning a *QueryResult. It is
// deferred with time.Now() evaluated when the statement starts.
func (o queryObserver) finishResult(kind QueryKind, sql string, args []any, inTx bool, start time.Time, result **QueryResult, err *error) {
	rows := int64(-1)
	if *err == nil && *result != nil && rowCountKnown((*result).Command) {
		rows = (*result).RowCount
	}
	o.emit(kind, sql, args, inTx, start, rows, *err)
}

// finishCount emits the event of a call returning a row count (COPY).
func (o queryObserver) finishCount(kind QueryKind, sql string, inTx bool, start time.Time, n *int64, err *error) {
	rows := int64(-1)
	if *err == nil {
		rows = *n
	}
	o.emit(kind, sql, nil, inTx, start, rows, *err)
}

func (o queryObserver) emit(kind QueryKind, sql string, args []any, inTx bool, start time.Time, rows int64, err error) {
	o.emitFinished(kind, sql, args, inTx, start, time.Now(), rows, err)
}

// emitFinished emits an event whose statement ended at finished: a pool
// reports the COMMIT or ROLLBACK of a transaction once its connection is
// released, without counting the release in DurationMs.
func (o queryObserver) emitFinished(kind QueryKind, sql string, args []any, inTx bool, start, finished time.Time, rows int64, err error) {
	event := QueryEvent{
		SQL:           sql,
		ParamCount:    len(args),
		StartTime:     start,
		DurationMs:    float64(finished.Sub(start).Nanoseconds()) / 1e6,
		RowCount:      rows,
		Err:           redactEventError(err, args),
		Kind:          kind,
		InTransaction: inTx,
	}
	defer func() {
		// The observer must never break the query or the connection.
		_ = recover()
	}()
	o(event)
}

// redactEventError keeps parameter values out of the event. Server errors
// (with a SQLSTATE) pass through as-is; a client-side error, such as a
// driver encoding error, may quote the value it failed on: every bound value
// (strings, numbers, booleans, times…) is looked for in its text form.
func redactEventError(err error, args []any) error {
	if err == nil || len(args) == 0 {
		return err
	}
	var sdkErr *Error
	if errors.As(err, &sdkErr) && sdkErr.Code != "" {
		return err
	}
	text := err.Error()
	for _, arg := range args {
		var value string
		switch v := arg.(type) {
		case string:
			value = v
		case *string:
			if v != nil {
				value = *v
			}
		case []byte:
			value = string(v)
		case fmt.Stringer:
			value = v.String()
		case nil:
		default:
			// Numbers, booleans and any other value in their default form.
			value = fmt.Sprint(v)
		}
		// Short values ("a", "FR") would match unrelated text.
		if len(value) >= 3 && strings.Contains(text, value) {
			return &Error{Message: "client-side error (message redacted: it contained a bound parameter value)"}
		}
	}
	return err
}
