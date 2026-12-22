package miracledb

// Contract tests of docs/guide/sdk-errors-notify-copy.md against the real
// server binary (MDB_SERVER_BIN), through Protocol "postgres" and "native":
// error fields and retryable, LISTEN / NOTIFY, COPY. Skipped without the
// binary unless MDB_REQUIRE_E2E=1.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func asMdbError(t *testing.T, err error) *Error {
	t.Helper()
	var mdbErr *Error
	if !errors.As(err, &mdbErr) {
		t.Fatalf("not a *miracledb.Error: %v", err)
	}
	return mdbErr
}

func TestErrorsNotifyCopyContract(t *testing.T) {
	s := startNativeServer(t, nil, "")
	for _, protocol := range []string{"postgres", "native"} {
		protocol := protocol
		t.Run(protocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			pool, err := NewPoolWithOptions(ctx, s.config(protocol), PoolOptions{MaxConns: 4})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			table := "enc_" + protocol
			if _, err := pool.Exec(ctx, "CREATE TABLE "+table+" (id integer PRIMARY KEY, label text, note text, n integer UNIQUE)"); err != nil {
				t.Fatal(err)
			}

			t.Run("1 errors", func(t *testing.T) { testErrorFieldsE2E(ctx, t, s, pool, table, protocol) })
			t.Run("2 listen notify", func(t *testing.T) { testListenNotifyE2E(ctx, t, s, pool, protocol) })
			t.Run("3 copy", func(t *testing.T) { testCopyE2E(ctx, t, s, pool, table, protocol) })
		})
	}
}

func testErrorFieldsE2E(ctx context.Context, t *testing.T, s *nativeServer, pool *Pool, table, protocol string) {
	if _, err := pool.Exec(ctx, "INSERT INTO "+table+" (id, n) VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, "INSERT INTO "+table+" (id, n) VALUES ($1, $2)", 2, 1)
	e := asMdbError(t, err)
	if e.Code != "23505" || e.SQLState() != "23505" || e.Retryable || e.Severity != "ERROR" || e.ServerMessage == "" {
		t.Fatalf("unique violation: %+v", e)
	}
	if !strings.Contains(e.Detail, "already exists") || !strings.Contains(e.Detail, "(1)") {
		t.Errorf("23505 detail %q", e.Detail)
	}
	if e.Constraint == "" || e.Table != table {
		t.Errorf("%s: constraint %q table %q", protocol, e.Constraint, e.Table)
	}
	if strings.Contains(e.Message, "VALUES (2") {
		t.Errorf("bound values in message: %s", e.Message)
	}

	// Serialization failure: the loser updates a row it had read before the
	// winner changed it.
	row := "ser-" + protocol
	if _, err := pool.Exec(ctx, "INSERT INTO typed (id, i64) VALUES ($1, 0)", row); err != nil {
		t.Fatal(err)
	}
	bRead, aDone := make(chan struct{}), make(chan struct{})
	var winner, loser error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(aDone)
		winner = pool.WithTransaction(ctx, func(tx *Transaction) error {
			select {
			case <-bRead:
			case <-ctx.Done():
			}
			_, err := tx.Exec(ctx, "UPDATE typed SET i64 = i64 + 1 WHERE id = $1", row)
			return err
		})
	}()
	go func() {
		defer wg.Done()
		loser = pool.WithTransaction(ctx, func(tx *Transaction) error {
			_, err := tx.Query(ctx, "SELECT i64 FROM typed WHERE id = $1", row)
			close(bRead)
			<-aDone
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, "UPDATE typed SET i64 = i64 + 1 WHERE id = $1", row)
			return err
		})
	}()
	wg.Wait()
	if winner != nil {
		t.Fatalf("winner: %v", winner)
	}
	l := asMdbError(t, loser)
	if l.Code != "40001" || !l.Retryable {
		t.Fatalf("serialization failure: %+v", l)
	}

	// A statement timeout is retryable (57014 raised by statement_timeout).
	config := s.config(protocol)
	config.StatementTimeoutMillis = 50
	slow, err := New(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close(ctx)
	_, err = slow.Query(ctx, "SELECT count(*) FROM generate_series(1, 200000000)")
	if te := asMdbError(t, err); te.Code != "57014" || !te.Retryable {
		t.Fatalf("statement timeout: %+v", te)
	}
	if _, err := slow.Query(ctx, "SELECT 1"); err != nil {
		t.Fatalf("client after timeout: %v", err)
	}
}

type notifyRecorder struct {
	mu   sync.Mutex
	got  []Notification
	wake chan struct{}
}

func newNotifyRecorder() *notifyRecorder { return &notifyRecorder{wake: make(chan struct{}, 1000)} }

func (r *notifyRecorder) callback(n Notification) {
	r.mu.Lock()
	r.got = append(r.got, n)
	r.mu.Unlock()
	r.wake <- struct{}{}
}

func (r *notifyRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

func (r *notifyRecorder) waitFor(t *testing.T, n int) []Notification {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for r.count() < n {
		select {
		case <-r.wake:
		case <-deadline:
			t.Fatalf("waited for %d notifications, got %d (the server must push notifications to an idle LISTEN session; the SDK listener does not poll)", n, r.count())
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Notification(nil), r.got...)
}

func testListenNotifyE2E(ctx context.Context, t *testing.T, s *nativeServer, pool *Pool, protocol string) {
	listenerClient, err := New(ctx, s.config(protocol))
	if err != nil {
		t.Fatal(err)
	}
	defer listenerClient.Close(ctx)
	sender, err := New(ctx, s.config(protocol))
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close(ctx)

	channel := "Orders_" + protocol // mixed case: quoted, not folded
	rec := newNotifyRecorder()
	sub, err := listenerClient.Listen(ctx, channel, rec.callback)
	if err != nil {
		t.Fatal(err)
	}
	// The lower-case name is another channel: LISTEN quotes the name, so
	// it is not folded, and pg_notify takes the exact text.
	lowerRec := newNotifyRecorder()
	lowerSub, err := listenerClient.Listen(ctx, strings.ToLower(channel), lowerRec.callback)
	if err != nil {
		t.Fatal(err)
	}
	if sub.Channel() != channel {
		t.Fatal(sub.Channel())
	}
	payload := "it's \"quoted\" $1 \t;--"
	if err := sender.Notify(ctx, channel, payload); err != nil {
		t.Fatal(err)
	}
	got := rec.waitFor(t, 1)
	if got[0].Channel != channel || got[0].Payload != payload {
		t.Fatalf("notification %+v", got[0])
	}
	if err := sender.Notify(ctx, strings.ToLower(channel), "lower"); err != nil {
		t.Fatal(err)
	}
	if lg := lowerRec.waitFor(t, 1); lg[0].Channel != strings.ToLower(channel) || lg[0].Payload != "lower" {
		t.Fatalf("lower-case notification %+v", lg[0])
	}
	if rec.count() != 1 || lowerRec.count() != 1 {
		t.Fatalf("case folded: %d / %d", rec.count(), lowerRec.count())
	}
	if err := lowerSub.Unlisten(ctx); err != nil {
		t.Fatal(err)
	}
	// pg_notify refuses a payload over 8000 bytes.
	if pe := asMdbError(t, sender.Notify(ctx, channel, strings.Repeat("x", 8001))); pe.Code != "22023" {
		t.Fatalf("oversized payload: %+v", pe)
	}
	// The listening client stays usable for queries meanwhile.
	if r, err := listenerClient.Query(ctx, "SELECT 1 AS one"); err != nil || len(r.Rows) != 1 {
		t.Fatalf("client query while listening: %v", err)
	}

	// Rolled back: never delivered; committed: delivered after COMMIT.
	errRollback := errors.New("rollback")
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		if _, err := tx.Exec(ctx, notifySQL, channel, "rolled-back"); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatal(err)
	}
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, err := tx.Exec(ctx, notifySQL, channel, "committed")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	got = rec.waitFor(t, 2)
	time.Sleep(300 * time.Millisecond)
	got = rec.waitFor(t, 2)
	if len(got) != 2 || got[1].Payload != "committed" {
		t.Fatalf("after rollback/commit: %+v", got)
	}

	// Pool listen on a second channel; one dedicated connection serves it.
	poolRec := newNotifyRecorder()
	poolSub, err := pool.Listen(ctx, "pool_"+protocol, poolRec.callback)
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Notify(ctx, "pool_"+protocol, "from-pool"); err != nil {
		t.Fatal(err)
	}
	if n := poolRec.waitFor(t, 1); n[0].Payload != "from-pool" || n[0].PID == 0 && protocol == "postgres" {
		t.Fatalf("pool notification %+v", n[0])
	}
	// A callback may unsubscribe itself.
	selfRec := newNotifyRecorder()
	var selfSub *Subscription
	var selfErr error
	unsubscribed := make(chan struct{})
	selfSub, err = pool.Listen(ctx, "self_"+protocol, func(n Notification) {
		selfRec.callback(n)
		selfErr = selfSub.Unlisten(ctx)
		close(unsubscribed)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Notify(ctx, "self_"+protocol, "once"); err != nil {
		t.Fatal(err)
	}
	<-unsubscribed
	if selfErr != nil {
		t.Fatal(selfErr)
	}
	if err := poolSub.Unlisten(ctx); err != nil {
		t.Fatal(err)
	}
	<-poolSub.Done()

	// After Unlisten nothing more arrives.
	if err := sub.Unlisten(ctx); err != nil {
		t.Fatal(err)
	}
	if err := sub.Unlisten(ctx); err != nil {
		t.Fatalf("second Unlisten: %v", err)
	}
	select {
	case <-sub.Done():
	default:
		t.Fatal("Done not closed after Unlisten")
	}
	if err := sender.Notify(ctx, channel, "after-unlisten"); err != nil {
		t.Fatal(err)
	}
	if err := pool.Notify(ctx, "self_"+protocol, "after-self-unlisten"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if rec.count() != 2 || selfRec.count() != 1 {
		t.Fatalf("delivered after Unlisten: %d / %d", rec.count(), selfRec.count())
	}

	// Resubscribing reopens a dedicated connection.
	again := newNotifyRecorder()
	sub2, err := listenerClient.Listen(ctx, channel, again.callback)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.Notify(ctx, channel, "again"); err != nil {
		t.Fatal(err)
	}
	again.waitFor(t, 1)

	// Invalid names are refused before any SQL.
	if _, err := listenerClient.Listen(ctx, "no-dash", again.callback); err != errInvalidChannel {
		t.Fatalf("invalid channel: %v", err)
	}
	if err := sender.Notify(ctx, "x;y", "p"); err != errInvalidChannel {
		t.Fatalf("invalid notify channel: %v", err)
	}

	// Close ends every subscription.
	if err := listenerClient.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sub2.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not end the subscription")
	}
	if sub2.Err() != nil {
		t.Fatalf("normal end reported an error: %v", sub2.Err())
	}
}

func copyValue(i int) []any {
	label := fmt.Sprintf("row %d", i)
	switch i % 5 {
	case 0:
		label = fmt.Sprintf("tab\there %d", i)
	case 1:
		label = fmt.Sprintf("back\\slash \\N %d", i)
	case 2:
		label = fmt.Sprintf("new\nline\r\n %d", i)
	case 3:
		label = fmt.Sprintf("é ✓ %d", i)
	}
	var note any = fmt.Sprintf("note-%d", i)
	if i%7 == 0 {
		note = nil
	}
	return []any{i, label, note, i}
}

// countingSource yields n rows lazily, recording how far it was consumed.
type countingSource struct {
	n, i, base int
	bad        int // row index whose id is invalid; -1 for none
}

func (c *countingSource) Next() bool { c.i++; return c.i <= c.n }
func (c *countingSource) Values() ([]any, error) {
	v := copyValue(c.base + c.i)
	if c.i == c.bad {
		v[0] = "not-a-number"
	}
	return v, nil
}
func (c *countingSource) Err() error { return nil }

// blockingSource yields rows, then blocks in Next until block is closed.
type blockingSource struct {
	rows  [][]any
	i     int
	block chan struct{}
}

func (b *blockingSource) Next() bool {
	if b.i < len(b.rows) {
		b.i++
		return true
	}
	<-b.block
	return false
}
func (b *blockingSource) Values() ([]any, error) { return b.rows[b.i-1], nil }
func (b *blockingSource) Err() error             { return nil }

func testCopyE2E(ctx context.Context, t *testing.T, s *nativeServer, pool *Pool, table, protocol string) {
	client, err := New(ctx, s.config(protocol))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(ctx)
	if protocol == "native" {
		visit := func([]*string) error { t.Fatal("visited on native"); return nil }
		_, e1 := client.CopyFrom(ctx, table, []string{"id"}, CopyRows([][]any{{1}}))
		_, e2 := client.CopyTo(ctx, table, visit)
		_, e3 := pool.CopyFrom(ctx, table, []string{"id"}, CopyRows([][]any{{1}}))
		_, e4 := pool.CopyTo(ctx, "SELECT 1", visit)
		var e5, e6 error
		if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
			_, e5 = tx.CopyFrom(ctx, table, []string{"id"}, CopyRows([][]any{{1}}))
			_, e6 = tx.CopyTo(ctx, table, visit)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for i, err := range []error{e1, e2, e3, e4, e5, e6} {
			if e := asMdbError(t, err); e.Code != "0A000" {
				t.Errorf("native call %d: %+v", i, e)
			}
		}
		// Nothing was sent: the connection is idle and usable.
		if _, err := client.Query(ctx, "SELECT 1"); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := pool.Exec(ctx, "DELETE FROM "+table); err != nil {
		t.Fatal(err)
	}
	const total = 10000
	src := &countingSource{n: total, bad: -1}
	n, err := client.CopyFrom(ctx, table, []string{"id", "label", "note", "n"}, src)
	if err != nil || n != total {
		t.Fatalf("CopyFrom: %d %v", n, err)
	}
	seen := 0
	n, err = client.CopyTo(ctx, "SELECT id, label, note, n FROM "+table+" ORDER BY id", func(row []*string) error {
		want := copyValue(seen + 1)
		if len(row) != 4 || row[0] == nil || *row[0] != fmt.Sprint(want[0]) || row[1] == nil || *row[1] != want[1] {
			return fmt.Errorf("row %d: %q", seen, derefRow(row))
		}
		if want[2] == nil {
			if row[2] != nil {
				return fmt.Errorf("row %d: NULL note came back as %q", seen, *row[2])
			}
		} else if row[2] == nil || *row[2] != want[2] {
			return fmt.Errorf("row %d: note %v", seen, row[2])
		}
		seen++
		return nil
	})
	if err != nil || n != total || seen != total {
		t.Fatalf("CopyTo: %d rows, %d visited, %v", n, seen, err)
	}
	// COPY table TO STDOUT (table form) through the pool.
	poolSeen := 0
	if n, err := pool.CopyTo(ctx, table, func([]*string) error { poolSeen++; return nil }); err != nil || n != total || poolSeen != total {
		t.Fatalf("pool CopyTo table: %d %d %v", n, poolSeen, err)
	}

	// A bad row in the middle aborts the whole COPY; nothing is written.
	bad := &countingSource{n: 5000, base: total, bad: 2500}
	_, err = client.CopyFrom(ctx, table, []string{"id", "label", "note", "n"}, bad)
	if e := asMdbError(t, err); e.Code == "" {
		t.Fatalf("bad row: %+v", e)
	}
	// A constraint failure (duplicate n) aborts too, through the pool.
	_, err = pool.CopyFrom(ctx, table, []string{"id", "n"}, CopyRows([][]any{{total + 1, total + 1}, {total + 2, 5}}))
	if e := asMdbError(t, err); e.Code != "23505" {
		t.Fatalf("duplicate in COPY: %+v", e)
	}
	// A source error aborts the COPY and is returned as is.
	sourceErr := errors.New("source broke")
	_, err = client.CopyFrom(ctx, table, []string{"id", "n"}, &failingSource{rows: 3, err: sourceErr})
	if !errors.Is(err, sourceErr) {
		t.Fatalf("source error: %v", err)
	}
	r, err := client.Query(ctx, "SELECT count(*) AS c FROM "+table)
	if err != nil || fmt.Sprint(r.Rows[0]["c"]) != fmt.Sprint(total) {
		t.Fatalf("table changed by aborted COPY: %v %v", r, err)
	}

	// A callback error stops iteration; the connection stays usable.
	stop := errors.New("stop at 100")
	visited := 0
	_, err = client.CopyTo(ctx, table, func([]*string) error {
		visited++
		if visited == 100 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || visited != 100 {
		t.Fatalf("callback error: %v after %d", err, visited)
	}
	if _, err := client.Query(ctx, "SELECT 1"); err != nil {
		t.Fatalf("connection unusable after callback error: %v", err)
	}
	// A database error inside COPY TO keeps its SQLSTATE.
	_, err = client.CopyTo(ctx, "SELECT 1 / (i - 50) FROM generate_series(1, 100) AS g(i)", func([]*string) error { return nil })
	if e := asMdbError(t, err); e.Code != "22012" {
		t.Fatalf("division by zero in COPY TO: %+v", e)
	}
	if _, err := client.CopyTo(ctx, table, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
	if _, err := client.CopyFrom(ctx, "Bad-Name", []string{"id"}, CopyRows(nil)); err != errInvalidBuilderIdentifier {
		t.Fatalf("invalid table: %v", err)
	}
	// Inside a transaction: visible to the transaction, gone on ROLLBACK,
	// kept on COMMIT.
	if _, err := pool.Exec(ctx, "DELETE FROM "+table); err != nil {
		t.Fatal(err)
	}
	errRollback := errors.New("rollback")
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		n, err := tx.CopyFrom(ctx, table, []string{"id", "label", "note", "n"}, &countingSource{n: 50, bad: -1})
		if err != nil || n != 50 {
			return fmt.Errorf("tx CopyFrom: %d %v", n, err)
		}
		seen := 0
		if n, err := tx.CopyTo(ctx, table, func([]*string) error { seen++; return nil }); err != nil || n != 50 || seen != 50 {
			return fmt.Errorf("tx CopyTo: %d %d %v", n, seen, err)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatal(err)
	}
	if r, err := pool.Query(ctx, "SELECT count(*) AS c FROM "+table); err != nil || fmt.Sprint(r.Rows[0]["c"]) != "0" {
		t.Fatalf("rolled-back COPY visible: %v %v", r, err)
	}
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, err := tx.CopyFrom(ctx, table, []string{"id", "label", "note", "n"}, &countingSource{n: 20, bad: -1})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := pool.Query(ctx, "SELECT count(*) AS c FROM "+table); err != nil || fmt.Sprint(r.Rows[0]["c"]) != "20" {
		t.Fatalf("committed COPY: %v %v", r, err)
	}
	// A failed COPY fails the transaction: COMMIT is refused.
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, err := tx.CopyFrom(ctx, table, []string{"id", "label", "note", "n"}, &countingSource{n: 10, base: 100, bad: 5})
		if err == nil {
			return errors.New("bad row accepted")
		}
		return nil
	})
	if err == nil {
		t.Fatal("transaction with a failed COPY committed")
	}
	if r, err := pool.Query(ctx, "SELECT count(*) AS c FROM "+table); err != nil || fmt.Sprint(r.Rows[0]["c"]) != "20" {
		t.Fatalf("after failed tx COPY: %v %v", r, err)
	}
	// tx.CopyTo with a server error (division by zero): the transaction is
	// failed, so COMMIT is refused.
	stopFirst := errors.New("stop at first row")
	var txCopyErr error
	visitedTx := 0
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, txCopyErr = tx.CopyTo(ctx, "SELECT 1 / (i - 5000) FROM generate_series(1, 10000) AS g(i)", func([]*string) error {
			visitedTx++
			return stopFirst
		})
		return nil
	})
	// MiracleDB computes the result before streaming it, so the error may
	// come before any row; the drain case itself is covered by
	// TestCopyToServerErrorDuringDrainFailsTransaction.
	if visitedTx == 1 && !errors.Is(txCopyErr, stopFirst) || visitedTx == 0 && asMdbError(t, txCopyErr).Code != "22012" || visitedTx > 1 {
		t.Fatalf("tx CopyTo: %v after %d rows", txCopyErr, visitedTx)
	}
	if err == nil {
		t.Fatal("transaction committed after a server error during the CopyTo drain")
	}
	// A visitor error without a server error leaves the transaction usable.
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, e := tx.CopyTo(ctx, table, func([]*string) error { return stopFirst })
		if !errors.Is(e, stopFirst) {
			return fmt.Errorf("visitor error: %v", e)
		}
		_, e = tx.Exec(ctx, "SELECT 1")
		return e
	})
	if err != nil {
		t.Fatalf("visitor error failed the transaction: %v", err)
	}

	// A blocked source: ctx cancel ends the COPY promptly with CopyFail and
	// the connection stays usable; nothing is written.
	block := make(chan struct{})
	defer close(block)
	cancelCtx, cancelCopy := context.WithCancel(ctx)
	time.AfterFunc(300*time.Millisecond, cancelCopy)
	start := time.Now()
	_, err = client.CopyFrom(cancelCtx, table, []string{"id", "label", "note", "n"}, &blockingSource{rows: [][]any{{900, "a", nil, 900}}, block: block})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled CopyFrom: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("cancelled CopyFrom took %v", elapsed)
	}
	if r, err := client.Query(ctx, "SELECT count(*) AS c FROM "+table+" WHERE id = 900"); err != nil || fmt.Sprint(r.Rows[0]["c"]) != "0" {
		t.Fatalf("after cancelled COPY: %v %v", r, err)
	}
	// A deadline (statement timeout analog) with a blocked source: the
	// COPY ends at the deadline, the connection stays usable. (MiracleDB
	// checks COPY rows at the end, so a server error while the source is
	// blocked is covered by TestCopyFromStopsOnServerErrorWithBlockedSource.)
	deadlineCtx, cancelDeadline := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelDeadline()
	start = time.Now()
	_, err = client.CopyFrom(deadlineCtx, table, []string{"id", "label", "note", "n"}, &blockingSource{rows: [][]any{{901, "a", nil, 901}}, block: block})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CopyFrom past its deadline: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("CopyFrom past its deadline took %v", elapsed)
	}
	if r, err := client.Query(ctx, "SELECT count(*) AS c FROM "+table+" WHERE id = 901"); err != nil || fmt.Sprint(r.Rows[0]["c"]) != "0" {
		t.Fatalf("after deadline COPY: %v %v", r, err)
	}

	stats := pool.Stats()
	if stats.AcquiredConns != 0 {
		t.Fatalf("pool connection still borrowed: %+v", stats)
	}
}

type failingSource struct {
	rows, i int
	err     error
}

func (f *failingSource) Next() bool { f.i++; return f.i <= f.rows }
func (f *failingSource) Values() ([]any, error) {
	if f.i == f.rows {
		return nil, f.err
	}
	return []any{100000 + f.i, 100000 + f.i}, nil
}
func (f *failingSource) Err() error { return nil }

func derefRow(row []*string) []any {
	out := make([]any, len(row))
	for i, v := range row {
		if v != nil {
			out[i] = *v
		}
	}
	return out
}
