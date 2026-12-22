package miracledb

// Session guardrails: per-session (or per-transaction) overrides of the
// server's estimated-cost, bytes-read, temporal-window and statement-timeout
// limits. See docs/guide/sdk-builder-schema-parity.md, section 2.
//
// The setters exist on *Client and *Transaction only. A *Pool does not reset
// session state when a connection is returned, so a session SET would reach
// whichever caller borrows that connection next.

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	guardMaxQueryCost      = "miracle.max_query_cost_ms"
	guardMaxBytesRead      = "miracle.max_bytes_read"
	guardMaxTemporalWindow = "miracle.max_temporal_window_ms"
	guardStatementTimeout  = "statement_timeout"
)

var (
	errInvalidGuardDuration  = &Error{Message: "miracledb: limit must be a non-negative integer of milliseconds, optionally followed by ms, s, m or h"}
	errInvalidGuardBytes     = &Error{Message: "miracledb: limit must be a non-negative integer of bytes, optionally followed by b, kb, mb, gb or tb"}
	errGuardOverflow         = &Error{Message: "miracledb: limit overflows a signed 64-bit integer"}
	errInvalidGuardDurValue  = &Error{Message: "miracledb: duration limit must be non-negative and a whole number of milliseconds"}
	errTransactionGuardReset = &Error{Message: "miracledb: guardrails cannot be reset on a transaction handle: a SET LOCAL value already ends with the transaction, and RESET would change the session after COMMIT"}
)

var guardDurationUnits = map[string]int64{
	"": 1, "ms": 1,
	"s": 1000, "sec": 1000, "secs": 1000, "second": 1000, "seconds": 1000,
	"m": 60_000, "min": 60_000, "mins": 60_000, "minute": 60_000, "minutes": 60_000,
	"h": 3_600_000, "hr": 3_600_000, "hour": 3_600_000, "hours": 3_600_000,
}

var guardByteUnits = map[string]int64{
	"": 1, "b": 1, "byte": 1, "bytes": 1,
	"kb": 1 << 10, "kib": 1 << 10,
	"mb": 1 << 20, "mib": 1 << 20,
	"gb": 1 << 30, "gib": 1 << 30,
	"tb": 1 << 40, "tib": 1 << 40,
}

// parseGuardLimit reads "<digits>[ ]<unit>" (case-insensitive, surrounding
// spaces allowed) and returns digits*multiplier. Signs, fractions, unknown
// units and int64 overflow are refused.
func parseGuardLimit(input string, units map[string]int64, invalid *Error) (int64, error) {
	text := strings.ToLower(strings.TrimSpace(input))
	end := 0
	for end < len(text) && text[end] >= '0' && text[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, invalid
	}
	unit := strings.TrimSpace(text[end:])
	multiplier, ok := units[unit]
	if !ok {
		return 0, invalid
	}
	number, err := strconv.ParseInt(text[:end], 10, 64)
	if err != nil {
		return 0, errGuardOverflow
	}
	if number > math.MaxInt64/multiplier {
		return 0, errGuardOverflow
	}
	return number * multiplier, nil
}

func parseGuardDuration(input string) (int64, error) {
	return parseGuardLimit(input, guardDurationUnits, errInvalidGuardDuration)
}

func parseGuardBytes(input string) (int64, error) {
	return parseGuardLimit(input, guardByteUnits, errInvalidGuardBytes)
}

func guardDurationMillis(d time.Duration) (int64, error) {
	if d < 0 || d%time.Millisecond != 0 {
		return 0, errInvalidGuardDurValue
	}
	return int64(d / time.Millisecond), nil
}

type guardExecer interface {
	Exec(context.Context, string, ...any) (*QueryResult, error)
}

// applyGuard sends SET [LOCAL] <variable> = <value>; the integer is the only
// interpolated part. Validation errors are returned before this is called.
func applyGuard(ctx context.Context, exec guardExecer, local bool, variable string, value int64) error {
	sql := "SET "
	if local {
		sql += "LOCAL "
	}
	_, err := exec.Exec(ctx, sql+variable+" = "+strconv.FormatInt(value, 10))
	return err
}

func resetGuard(ctx context.Context, exec guardExecer, variable string) error {
	_, err := exec.Exec(ctx, "RESET "+variable)
	return err
}

func setGuardString(ctx context.Context, exec guardExecer, local bool, variable, limit string, parse func(string) (int64, error)) error {
	value, err := parse(limit)
	if err != nil {
		return err
	}
	return applyGuard(ctx, exec, local, variable, value)
}

func setGuardDuration(ctx context.Context, exec guardExecer, local bool, variable string, d time.Duration) error {
	value, err := guardDurationMillis(d)
	if err != nil {
		return err
	}
	return applyGuard(ctx, exec, local, variable, value)
}

// SetMaxQueryCost sets miracle.max_query_cost_ms for this session: a query
// whose estimated duration exceeds it fails with SQLSTATE 54000. limit is a
// non-negative integer of milliseconds, optionally with a unit (ms, s, m, h
// and their long forms), for example "250", "2s" or "1 min". Invalid input is
// refused before any SQL is sent. ResetMaxQueryCost returns to the server
// value.
func (c *Client) SetMaxQueryCost(ctx context.Context, limit string) error {
	return setGuardString(ctx, c, false, guardMaxQueryCost, limit, parseGuardDuration)
}

// SetMaxQueryCostDuration is SetMaxQueryCost with a time.Duration, which must
// be a non-negative whole number of milliseconds.
func (c *Client) SetMaxQueryCostDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, c, false, guardMaxQueryCost, limit)
}

// ResetMaxQueryCost sends RESET miracle.max_query_cost_ms.
func (c *Client) ResetMaxQueryCost(ctx context.Context) error {
	return resetGuard(ctx, c, guardMaxQueryCost)
}

// SetMaxBytesRead sets miracle.max_bytes_read for this session: a query whose
// estimated or actual bytes read exceed it fails with SQLSTATE 54000. limit is
// a non-negative integer of bytes, optionally with a unit (b, kb/kib, mb/mib,
// gb/gib, tb/tib, all powers of 1024), for example "1 KB". The server lets a
// session lower its limit, never raise it.
func (c *Client) SetMaxBytesRead(ctx context.Context, limit string) error {
	return setGuardString(ctx, c, false, guardMaxBytesRead, limit, parseGuardBytes)
}

// ResetMaxBytesRead sends RESET miracle.max_bytes_read.
func (c *Client) ResetMaxBytesRead(ctx context.Context) error {
	return resetGuard(ctx, c, guardMaxBytesRead)
}

// SetMaxTemporalWindow sets miracle.max_temporal_window_ms for this session:
// a FOR SYSTEM_TIME BETWEEN window wider than it fails with SQLSTATE 54000.
// limit uses the duration units of SetMaxQueryCost.
func (c *Client) SetMaxTemporalWindow(ctx context.Context, limit string) error {
	return setGuardString(ctx, c, false, guardMaxTemporalWindow, limit, parseGuardDuration)
}

// SetMaxTemporalWindowDuration is SetMaxTemporalWindow with a time.Duration.
func (c *Client) SetMaxTemporalWindowDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, c, false, guardMaxTemporalWindow, limit)
}

// ResetMaxTemporalWindow sends RESET miracle.max_temporal_window_ms.
func (c *Client) ResetMaxTemporalWindow(ctx context.Context) error {
	return resetGuard(ctx, c, guardMaxTemporalWindow)
}

// SetStatementTimeout sets statement_timeout for this session: a statement
// running longer fails with SQLSTATE 57014. limit uses the duration units of
// SetMaxQueryCost; "0" disables the timeout.
func (c *Client) SetStatementTimeout(ctx context.Context, limit string) error {
	return setGuardString(ctx, c, false, guardStatementTimeout, limit, parseGuardDuration)
}

// SetStatementTimeoutDuration is SetStatementTimeout with a time.Duration.
func (c *Client) SetStatementTimeoutDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, c, false, guardStatementTimeout, limit)
}

// ResetStatementTimeout sends RESET statement_timeout.
func (c *Client) ResetStatementTimeout(ctx context.Context) error {
	return resetGuard(ctx, c, guardStatementTimeout)
}

// SetMaxQueryCost is Client.SetMaxQueryCost for this transaction only: it
// sends SET LOCAL, so the value ends with the transaction.
func (tx *Transaction) SetMaxQueryCost(ctx context.Context, limit string) error {
	return setGuardString(ctx, tx, true, guardMaxQueryCost, limit, parseGuardDuration)
}

// SetMaxQueryCostDuration is SetMaxQueryCost with a time.Duration.
func (tx *Transaction) SetMaxQueryCostDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, tx, true, guardMaxQueryCost, limit)
}

// ResetMaxQueryCost is refused before any SQL is sent: a SET LOCAL value
// already ends with the transaction, and RESET would survive COMMIT as a
// session change reaching the next borrower of a pooled connection.
func (tx *Transaction) ResetMaxQueryCost(ctx context.Context) error {
	return errTransactionGuardReset
}

// SetMaxBytesRead is Client.SetMaxBytesRead with SET LOCAL.
func (tx *Transaction) SetMaxBytesRead(ctx context.Context, limit string) error {
	return setGuardString(ctx, tx, true, guardMaxBytesRead, limit, parseGuardBytes)
}

// ResetMaxBytesRead is refused before any SQL is sent: a SET LOCAL value
// already ends with the transaction, and RESET would survive COMMIT as a
// session change reaching the next borrower of a pooled connection.
func (tx *Transaction) ResetMaxBytesRead(ctx context.Context) error {
	return errTransactionGuardReset
}

// SetMaxTemporalWindow is Client.SetMaxTemporalWindow with SET LOCAL.
func (tx *Transaction) SetMaxTemporalWindow(ctx context.Context, limit string) error {
	return setGuardString(ctx, tx, true, guardMaxTemporalWindow, limit, parseGuardDuration)
}

// SetMaxTemporalWindowDuration is SetMaxTemporalWindow with a time.Duration.
func (tx *Transaction) SetMaxTemporalWindowDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, tx, true, guardMaxTemporalWindow, limit)
}

// ResetMaxTemporalWindow is refused before any SQL is sent: a SET LOCAL value
// already ends with the transaction, and RESET would survive COMMIT as a
// session change reaching the next borrower of a pooled connection.
func (tx *Transaction) ResetMaxTemporalWindow(ctx context.Context) error {
	return errTransactionGuardReset
}

// SetStatementTimeout is Client.SetStatementTimeout with SET LOCAL.
func (tx *Transaction) SetStatementTimeout(ctx context.Context, limit string) error {
	return setGuardString(ctx, tx, true, guardStatementTimeout, limit, parseGuardDuration)
}

// SetStatementTimeoutDuration is SetStatementTimeout with a time.Duration.
func (tx *Transaction) SetStatementTimeoutDuration(ctx context.Context, limit time.Duration) error {
	return setGuardDuration(ctx, tx, true, guardStatementTimeout, limit)
}

// ResetStatementTimeout is refused before any SQL is sent: a SET LOCAL value
// already ends with the transaction, and RESET would survive COMMIT as a
// session change reaching the next borrower of a pooled connection.
func (tx *Transaction) ResetStatementTimeout(ctx context.Context) error {
	return errTransactionGuardReset
}
