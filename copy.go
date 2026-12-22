package miracledb

// COPY (docs/guide/sdk-errors-notify-copy.md): CopyFrom streams rows with
// COPY table (columns) FROM STDIN in text format (the server has no binary
// COPY, so pgx's binary CopyFrom is not used); CopyTo reads COPY ... TO
// STDOUT row by row. PostgreSQL protocol only.

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// CopySource yields the rows of CopyFrom, consumed lazily. It has the
// method set of pgx.CopyFromSource, so pgx.CopyFromRows, pgx.CopyFromSlice
// and pgx.CopyFromFunc values work too.
type CopySource interface {
	// Next advances to the next row; false at the end or on error.
	Next() bool
	// Values returns the current row, one value per column.
	Values() ([]any, error)
	// Err returns the error that stopped Next, if any.
	Err() error
}

type copyRows struct {
	rows [][]any
	i    int
}

// CopyRows returns a CopySource over rows held in memory.
func CopyRows(rows [][]any) CopySource { return &copyRows{rows: rows, i: -1} }

func (r *copyRows) Next() bool             { r.i++; return r.i < len(r.rows) }
func (r *copyRows) Values() ([]any, error) { return r.rows[r.i], nil }
func (r *copyRows) Err() error             { return nil }

// copyBatchBytes is how much encoded data CopyFrom buffers before sending.
const copyBatchBytes = 64 << 10

func copyNeedsPostgres(call string) *Error {
	return &Error{
		Message:  "miracledb: " + call + " needs the PostgreSQL protocol (Protocol \"postgres\"); the native protocol has no COPY",
		Code:     "0A000",
		Severity: "ERROR",
	}
}

var (
	errCopyNoColumns   = &Error{Message: "miracledb: CopyFrom needs at least one column"}
	errCopyNilSource   = &Error{Message: "miracledb: CopyFrom requires a non-nil row source"}
	errCopyNilVisit    = &Error{Message: "miracledb: CopyTo requires a non-nil callback"}
	errCopyEmptySource = &Error{Message: "miracledb: CopyTo needs a table name or a query"}
	// Sent to the server in CopyFail: generic, never a row value.
	errCopySourceFailed = errors.New("COPY aborted by the client")
)

// copyFromSQL validates the identifiers and builds the COPY statement.
func copyFromSQL(table string, columns []string) (string, error) {
	if !validBuilderIdentifier(table) {
		return "", errInvalidBuilderIdentifier
	}
	if len(columns) == 0 {
		return "", errCopyNoColumns
	}
	quoted := make([]string, len(columns))
	for i, column := range columns {
		if !validBuilderIdentifier(column) {
			return "", errInvalidBuilderIdentifier
		}
		quoted[i] = quoteBuilderIdentifier(column)
	}
	return "COPY " + quoteBuilderIdentifier(table) + " (" + strings.Join(quoted, ", ") + ") FROM STDIN", nil
}

// copyToSQL reads a table when source is an identifier, else a query.
func copyToSQL(source string) (string, error) {
	trimmed := strings.TrimSpace(source)
	if trimmed == "" {
		return "", errCopyEmptySource
	}
	if validBuilderIdentifier(trimmed) {
		return "COPY " + quoteBuilderIdentifier(trimmed) + " TO STDOUT", nil
	}
	return "COPY (" + trimmed + ") TO STDOUT", nil
}

// appendCopyValue appends one value in COPY text format. Errors name the
// type, never the value.
func appendCopyValue(buf []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(buf, `\N`...), nil
	case string:
		return appendCopyText(buf, v)
	case []byte:
		if v == nil {
			return append(buf, `\N`...), nil
		}
		// bytea hex input, its backslash escaped for COPY.
		buf = append(buf, `\\x`...)
		return append(buf, hex.EncodeToString(v)...), nil
	case bool:
		if v {
			return append(buf, 't'), nil
		}
		return append(buf, 'f'), nil
	case int:
		return strconv.AppendInt(buf, int64(v), 10), nil
	case int8:
		return strconv.AppendInt(buf, int64(v), 10), nil
	case int16:
		return strconv.AppendInt(buf, int64(v), 10), nil
	case int32:
		return strconv.AppendInt(buf, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(buf, v, 10), nil
	case uint:
		return strconv.AppendUint(buf, uint64(v), 10), nil
	case uint8:
		return strconv.AppendUint(buf, uint64(v), 10), nil
	case uint16:
		return strconv.AppendUint(buf, uint64(v), 10), nil
	case uint32:
		return strconv.AppendUint(buf, uint64(v), 10), nil
	case uint64:
		return strconv.AppendUint(buf, v, 10), nil
	case float32:
		return appendCopyFloat(buf, float64(v), 32), nil
	case float64:
		return appendCopyFloat(buf, v, 64), nil
	case time.Time:
		return v.AppendFormat(buf, "2006-01-02 15:04:05.999999999Z07:00"), nil
	case driver.Valuer:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return append(buf, `\N`...), nil
		}
		inner, err := v.Value()
		if err != nil {
			return nil, fmt.Errorf("value of type %T: %w", value, err)
		}
		if _, again := inner.(driver.Valuer); again {
			return nil, fmt.Errorf("unsupported value of type %T", value)
		}
		return appendCopyValue(buf, inner)
	case fmt.Stringer:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
			return append(buf, `\N`...), nil
		}
		return appendCopyText(buf, v.String())
	}
	rv := reflect.ValueOf(value)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return append(buf, `\N`...), nil
		}
		return appendCopyValue(buf, rv.Elem().Interface())
	}
	return nil, fmt.Errorf("unsupported value of type %T", value)
}

func appendCopyFloat(buf []byte, f float64, bits int) []byte {
	switch {
	case math.IsNaN(f):
		return append(buf, "NaN"...)
	case math.IsInf(f, 1):
		return append(buf, "Infinity"...)
	case math.IsInf(f, -1):
		return append(buf, "-Infinity"...)
	}
	return strconv.AppendFloat(buf, f, 'g', -1, bits)
}

// appendCopyText escapes backslash, tab, newline and carriage return.
func appendCopyText(buf []byte, s string) ([]byte, error) {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			buf = append(buf, '\\', '\\')
		case '\t':
			buf = append(buf, '\\', 't')
		case '\n':
			buf = append(buf, '\\', 'n')
		case '\r':
			buf = append(buf, '\\', 'r')
		case 0:
			return nil, errors.New("text value contains a NUL byte")
		default:
			buf = append(buf, c)
		}
	}
	return buf, nil
}

// encodeCopyRow appends one COPY text line.
func encodeCopyRow(buf []byte, values []any, columns []string) ([]byte, error) {
	if len(values) != len(columns) {
		return nil, fmt.Errorf("row has %d values for %d columns", len(values), len(columns))
	}
	for i, value := range values {
		if i > 0 {
			buf = append(buf, '\t')
		}
		var err error
		buf, err = appendCopyValue(buf, value)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", columns[i], err)
		}
	}
	return append(buf, '\n'), nil
}

// copyIdleWake bounds how long copyReader.Read waits for the source with
// nothing to send. Read then returns (0, nil): pgconn's sending goroutine
// checks whether the server ended the COPY (an error while the source is
// slow or blocked) and calls Read again otherwise. Nothing is sent to the
// server by this wake-up.
const copyIdleWake = 50 * time.Millisecond

// copyAbortGrace is how long CopyFrom waits for the server to answer the
// CopyFail sent after ctx ended before it closes the connection.
const copyAbortGrace = 5 * time.Second

// copyReader is the io.Reader handed to pgconn.CopyFrom. A producer
// goroutine encodes rows into pending; Read hands over whatever is ready
// (so a slow source is not held back until a full batch), and stops on
// ctx.Done() or a source failure. The producer pauses while copyBatchBytes
// are pending.
type copyReader struct {
	ctx     context.Context
	mu      sync.Mutex
	pending []byte
	done    bool  // the producer finished (end of rows or failure)
	failed  error // source or encoding failure
	stopped bool  // CopyFrom returned: the producer must stop
	ready   chan struct{}
	space   chan struct{}
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (r *copyReader) Read(p []byte) (int, error) {
	timer := time.NewTimer(copyIdleWake)
	defer timer.Stop()
	for {
		if r.ctx.Err() != nil {
			return 0, errCopySourceFailed
		}
		r.mu.Lock()
		if len(r.pending) > 0 {
			n := copy(p, r.pending)
			r.pending = r.pending[:copy(r.pending, r.pending[n:])]
			r.mu.Unlock()
			signal(r.space)
			return n, nil
		}
		if r.failed != nil {
			r.mu.Unlock()
			return 0, errCopySourceFailed
		}
		if r.done {
			r.mu.Unlock()
			return 0, io.EOF
		}
		r.mu.Unlock()
		select {
		case <-r.ready:
		case <-r.ctx.Done():
			return 0, errCopySourceFailed
		case <-timer.C:
			return 0, nil
		}
	}
}

// produce runs in its own goroutine. It never touches rows again once
// CopyFrom has returned.
func (r *copyReader) produce(rows CopySource, columns []string) {
	var row []byte
	finish := func(err error) {
		r.mu.Lock()
		r.done = true
		r.failed = err
		r.mu.Unlock()
		signal(r.ready)
	}
	for {
		r.mu.Lock()
		for len(r.pending) >= copyBatchBytes && !r.stopped {
			r.mu.Unlock()
			<-r.space
			r.mu.Lock()
		}
		stopped := r.stopped
		r.mu.Unlock()
		if stopped || !rows.Next() {
			break
		}
		r.mu.Lock()
		stopped = r.stopped
		r.mu.Unlock()
		if stopped {
			return
		}
		values, err := rows.Values()
		if err != nil {
			finish(err)
			return
		}
		row, err = encodeCopyRow(row[:0], values, columns)
		if err != nil {
			finish(err)
			return
		}
		r.mu.Lock()
		r.pending = append(r.pending, row...)
		r.mu.Unlock()
		signal(r.ready)
	}
	r.mu.Lock()
	stopped := r.stopped
	r.mu.Unlock()
	if stopped {
		return
	}
	finish(rows.Err())
}

// copyFrom streams rows through COPY ... FROM STDIN on pg. It returns as
// soon as the server ends the COPY (error), ctx ends or the source fails,
// even while the source is blocked in Next: the producer goroutine then
// stops at its next step without calling Values. ctx ending sends
// CopyFail, so the connection stays usable unless the server does not
// answer within copyAbortGrace.
func copyFrom(ctx context.Context, pg *pgconn.PgConn, sql string, columns []string, rows CopySource) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, newError("copying rows", err)
	}
	r := &copyReader{ctx: ctx, ready: make(chan struct{}, 1), space: make(chan struct{}, 1)}
	go r.produce(rows, columns)
	// pgconn closes the connection when its context ends; the COPY is
	// ended with CopyFail instead (Read returns on ctx.Done()), and the
	// connection is closed only if the server does not answer in time.
	pgCtx, cancelPg := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelPg()
	stopWatch := context.AfterFunc(ctx, func() {
		t := time.AfterFunc(copyAbortGrace, cancelPg)
		<-pgCtx.Done()
		t.Stop()
	})
	defer stopWatch()
	tag, err := pg.CopyFrom(pgCtx, r, sql)
	r.mu.Lock()
	r.stopped = true
	failed := r.failed
	r.mu.Unlock()
	signal(r.space)
	if failed != nil {
		return 0, newError("copying rows", failed)
	}
	if ctxErr := ctx.Err(); ctxErr != nil && err != nil {
		return 0, &Error{Message: "copying rows: " + ctxErr.Error(), cause: ctxErr}
	}
	if err != nil {
		return 0, wrapPgError("copying rows", err)
	}
	return tag.RowsAffected(), nil
}

// copyLineWriter splits COPY TO output into lines (an unescaped newline
// always ends a row in text format) and visits each decoded row. After a
// callback error the rest is read and discarded so the connection stays
// usable.
type copyLineWriter struct {
	visit   func([]*string) error
	partial []byte
	err     error
}

func (w *copyLineWriter) Write(data []byte) (int, error) {
	n := len(data)
	if w.err != nil {
		return n, nil
	}
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			w.partial = append(w.partial, data...)
			break
		}
		line := data[:i]
		if len(w.partial) > 0 {
			line = append(w.partial, line...)
			w.partial = w.partial[:0]
		}
		data = data[i+1:]
		if err := w.visit(decodeCopyLine(line)); err != nil {
			w.err = err
			w.partial = nil
			return n, nil
		}
	}
	return n, nil
}

func (w *copyLineWriter) flush() {
	if w.err == nil && len(w.partial) > 0 {
		line := w.partial
		w.partial = nil
		w.err = w.visit(decodeCopyLine(line))
	}
}

// decodeCopyLine splits a COPY text line into fields; \N is nil.
func decodeCopyLine(line []byte) []*string {
	var out []*string
	for {
		i := bytes.IndexByte(line, '\t')
		field := line
		if i >= 0 {
			field = line[:i]
		}
		if string(field) == `\N` {
			out = append(out, nil)
		} else {
			s := unescapeCopyText(field)
			out = append(out, &s)
		}
		if i < 0 {
			return out
		}
		line = line[i+1:]
	}
}

// unescapeCopyText decodes PostgreSQL's COPY text escapes.
func unescapeCopyText(field []byte) string {
	if bytes.IndexByte(field, '\\') < 0 {
		return string(field)
	}
	out := make([]byte, 0, len(field))
	for i := 0; i < len(field); i++ {
		c := field[i]
		if c != '\\' || i+1 == len(field) {
			out = append(out, c)
			continue
		}
		i++
		switch e := field[i]; e {
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'v':
			out = append(out, '\v')
		case 'x':
			value, digits := 0, 0
			for digits < 2 && i+1 < len(field) && isHexDigit(field[i+1]) {
				i++
				value = value*16 + hexValue(field[i])
				digits++
			}
			if digits == 0 {
				out = append(out, 'x')
			} else {
				out = append(out, byte(value))
			}
		case '0', '1', '2', '3', '4', '5', '6', '7':
			value := int(e - '0')
			for digits := 1; digits < 3 && i+1 < len(field) && field[i+1] >= '0' && field[i+1] <= '7'; digits++ {
				i++
				value = value*8 + int(field[i]-'0')
			}
			out = append(out, byte(value))
		default:
			out = append(out, e)
		}
	}
	return string(out)
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func hexValue(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	}
	return int(c-'A') + 10
}

// copyTo reads COPY ... TO STDOUT on pg and visits each row. serverErr is
// the error the server (or the connection) reported, also when a visit
// error came first and the server failed while the rest was drained; err is
// the error for the caller (the visit error wins).
func copyTo(ctx context.Context, pg *pgconn.PgConn, sql string, visit func([]*string) error) (n int64, err, serverErr error) {
	w := &copyLineWriter{visit: visit}
	tag, pgErr := pg.CopyTo(ctx, w, sql)
	if pgErr == nil {
		w.flush()
	} else {
		serverErr = wrapPgError("copying rows", pgErr)
	}
	if w.err != nil {
		return 0, wrapPgError("visiting row", w.err), serverErr
	}
	if serverErr != nil {
		return 0, serverErr, serverErr
	}
	return tag.RowsAffected(), nil, nil
}

// CopyFrom copies rows into table with COPY table (columns) FROM STDIN
// (text format, values escaped by the SDK) and returns the number of rows
// copied. rows is consumed lazily; encoded rows are sent as soon as they
// are ready (at most about 64 KiB wait), and CopyFrom returns as soon as
// ctx ends or the server reports an error, even while rows blocks in Next.
// Values: nil, string, []byte (bytea), bool, integers, floats, time.Time,
// driver.Valuer, fmt.Stringer and pointers to these; anything else fails
// with the column name and the value's type. Table and column names must
// match [a-z_][a-z0-9_]*; they are quoted. A failure mid-copy (bad value,
// constraint, source error) aborts the whole COPY: no row of it is written,
// and a server error keeps its SQLSTATE. PostgreSQL protocol only: on the
// native protocol it returns an *Error with Code "0A000" without sending
// anything.
func (c *Client) CopyFrom(ctx context.Context, table string, columns []string, rows CopySource) (n int64, err error) {
	if c.native != nil {
		return 0, copyNeedsPostgres("CopyFrom")
	}
	sql, err := copyFromSQL(table, columns)
	if err != nil {
		return 0, err
	}
	if rows == nil {
		return 0, errCopyNilSource
	}
	if c.conn == nil {
		return 0, &Error{Message: "client not connected (or already closed)"}
	}
	if c.observer != nil {
		defer c.observer.finishCount(QueryKindCopy, sql, false, time.Now(), &n, &err)
	}
	return copyFrom(ctx, c.conn.PgConn(), sql, columns, rows)
}

// CopyTo reads COPY (query) TO STDOUT, or COPY table TO STDOUT when source
// is a table name ([a-z_][a-z0-9_]*), and passes each row to visit as text
// values (nil for NULL), one row at a time; it returns the number of rows.
// Callback rules are QueryEach's: a nil callback is refused before any SQL;
// if visit returns an error, no further row is visited, the rest of the
// output is read and discarded, the error reaches the caller and the
// connection stays usable; visit must not use this client while it runs.
// PostgreSQL protocol only: on the native protocol it returns an *Error
// with Code "0A000" without sending anything.
func (c *Client) CopyTo(ctx context.Context, source string, visit func(row []*string) error) (n int64, err error) {
	if c.native != nil {
		return 0, copyNeedsPostgres("CopyTo")
	}
	if visit == nil {
		return 0, errCopyNilVisit
	}
	sql, err := copyToSQL(source)
	if err != nil {
		return 0, err
	}
	if c.conn == nil {
		return 0, &Error{Message: "client not connected (or already closed)"}
	}
	if c.observer != nil {
		defer c.observer.finishCount(QueryKindCopy, sql, false, time.Now(), &n, &err)
	}
	n, err, _ = copyTo(ctx, c.conn.PgConn(), sql, visit)
	return n, err
}

// CopyFrom is Client.CopyFrom on one pooled connection, held until the
// COPY ends.
func (p *Pool) CopyFrom(ctx context.Context, table string, columns []string, rows CopySource) (n int64, err error) {
	if p.native != nil {
		return 0, copyNeedsPostgres("CopyFrom")
	}
	sql, err := copyFromSQL(table, columns)
	if err != nil {
		return 0, err
	}
	if rows == nil {
		return 0, errCopyNilSource
	}
	if p.pool == nil {
		return 0, &Error{Message: "pool not initialized"}
	}
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return 0, wrapPgError("acquiring connection", err)
	}
	// Deferred before the release, so it runs after it: the event is
	// reported once the connection is back in the pool.
	if p.observer != nil {
		defer p.observer.finishCount(QueryKindCopy, sql, false, time.Now(), &n, &err)
	}
	defer conn.Release()
	return copyFrom(ctx, conn.Conn().PgConn(), sql, columns, rows)
}

// CopyTo is Client.CopyTo on one pooled connection, held until iteration
// and cleanup end.
func (p *Pool) CopyTo(ctx context.Context, source string, visit func(row []*string) error) (n int64, err error) {
	if p.native != nil {
		return 0, copyNeedsPostgres("CopyTo")
	}
	if visit == nil {
		return 0, errCopyNilVisit
	}
	sql, err := copyToSQL(source)
	if err != nil {
		return 0, err
	}
	if p.pool == nil {
		return 0, &Error{Message: "pool not initialized"}
	}
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return 0, wrapPgError("acquiring connection", err)
	}
	// Deferred before the release, so it runs after it: the event is
	// reported once the connection is back in the pool.
	if p.observer != nil {
		defer p.observer.finishCount(QueryKindCopy, sql, false, time.Now(), &n, &err)
	}
	defer conn.Release()
	n, err, _ = copyTo(ctx, conn.Conn().PgConn(), sql, visit)
	return n, err
}

// pgConnOf returns the PostgreSQL connection under a transaction driver, or
// nil on the native protocol.
func pgConnOf(driver transactionDriver) *pgconn.PgConn {
	if d, ok := driver.(interface{ Conn() *pgx.Conn }); ok && d.Conn() != nil {
		return d.Conn().PgConn()
	}
	return nil
}

// CopyFrom is Client.CopyFrom inside the transaction: the rows become
// visible at COMMIT and disappear on ROLLBACK. Any failure once the COPY
// has started (bad value, constraint, source error: the SDK then aborts
// the COPY on the server) fails the transaction like a failed statement.
func (tx *Transaction) CopyFrom(ctx context.Context, table string, columns []string, rows CopySource) (copied int64, copyErr error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.usable(); err != nil {
		return 0, err
	}
	pg := pgConnOf(tx.driver)
	if pg == nil {
		return 0, copyNeedsPostgres("CopyFrom")
	}
	sql, err := copyFromSQL(table, columns)
	if err != nil {
		return 0, err
	}
	if rows == nil {
		return 0, errCopyNilSource
	}
	if tx.observer != nil {
		defer tx.observer.finishCount(QueryKindCopy, sql, true, time.Now(), &copied, &copyErr)
	}
	n, err := copyFrom(ctx, pg, sql, columns, rows)
	if err != nil {
		return 0, tx.remember(err)
	}
	return n, nil
}

// CopyTo is Client.CopyTo inside the transaction (it sees the
// transaction's own writes). visit must not use the transaction.
func (tx *Transaction) CopyTo(ctx context.Context, source string, visit func(row []*string) error) (copied int64, copyErr error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.usable(); err != nil {
		return 0, err
	}
	pg := pgConnOf(tx.driver)
	if pg == nil {
		return 0, copyNeedsPostgres("CopyTo")
	}
	if visit == nil {
		return 0, errCopyNilVisit
	}
	sql, err := copyToSQL(source)
	if err != nil {
		return 0, err
	}
	if tx.observer != nil {
		defer tx.observer.finishCount(QueryKindCopy, sql, true, time.Now(), &copied, &copyErr)
	}
	n, err, serverErr := copyTo(ctx, pg, sql, visit)
	if serverErr != nil {
		// The server failed the statement, also when it did so while a
		// visit error was draining the rest: the transaction is failed.
		tx.remember(serverErr)
	}
	return n, err
}
