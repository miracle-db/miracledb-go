package miracledb

// Contract tests of docs/guide/sdk-observability.md against the real server
// binary (MDB_SERVER_BIN), through Protocol "postgres" and "native".
// Skipped without the binary unless MDB_REQUIRE_E2E=1.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// eventLog collects QueryEvents; safe for concurrent observers.
type eventLog struct {
	mu     sync.Mutex
	events []QueryEvent
}

func (l *eventLog) observe(e QueryEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

// take returns the collected events and clears the log.
func (l *eventLog) take() []QueryEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.events
	l.events = nil
	return out
}

func onlyEvent(t *testing.T, events []QueryEvent) QueryEvent {
	t.Helper()
	if len(events) != 1 {
		t.Fatalf("want 1 event, got %d: %+v", len(events), events)
	}
	return events[0]
}

func TestQueryObserverContract(t *testing.T) {
	s := startNativeServer(t, nil, "")
	for _, protocol := range []string{"postgres", "native"} {
		protocol := protocol
		t.Run(protocol, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			log := &eventLog{}
			client, err := New(ctx, s.config(protocol), WithQueryObserver(log.observe))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(ctx)
			table := "obs_" + protocol
			if _, err := client.Exec(ctx, "CREATE TABLE "+table+" (id integer PRIMARY KEY, label text)"); err != nil {
				t.Fatal(err)
			}
			create := onlyEvent(t, log.take())
			if create.Kind != QueryKindQuery || create.RowCount != -1 || create.Err != nil || create.InTransaction {
				t.Errorf("create event: %+v", create)
			}

			t.Run("success", func(t *testing.T) {
				secret := "s3cr3t-" + protocol
				if _, err := client.Exec(ctx, "INSERT INTO "+table+" (id, label) VALUES ($1, $2)", 1, secret); err != nil {
					t.Fatal(err)
				}
				insert := onlyEvent(t, log.take())
				if insert.Kind != QueryKindQuery || insert.ParamCount != 2 || insert.RowCount != 1 || insert.Err != nil {
					t.Errorf("insert event: %+v", insert)
				}
				sql := "SELECT id, label FROM " + table + " WHERE label = $1"
				res, err := client.Query(ctx, sql, secret)
				if err != nil || len(res.Rows) != 1 {
					t.Fatalf("select: %v %+v", err, res)
				}
				e := onlyEvent(t, log.take())
				if e.SQL != sql || e.ParamCount != 1 || e.RowCount != 1 || e.Err != nil ||
					e.Kind != QueryKindQuery || e.InTransaction || e.DurationMs < 0 || e.StartTime.IsZero() {
					t.Errorf("select event: %+v", e)
				}
				for _, ev := range []QueryEvent{insert, e} {
					if strings.Contains(fmt.Sprintf("%+v", ev), secret) {
						t.Errorf("bound value in event: %+v", ev)
					}
				}
			})

			t.Run("failure", func(t *testing.T) {
				_, err := client.Query(ctx, "SELEC 1")
				if asMdbError(t, err).Code != "42601" {
					t.Fatalf("want 42601, got %v", err)
				}
				e := onlyEvent(t, log.take())
				var mdbErr *Error
				if !errors.As(e.Err, &mdbErr) || mdbErr.Code != "42601" || e.RowCount != -1 || e.SQL != "SELEC 1" {
					t.Errorf("failure event: %+v", e)
				}
			})

			t.Run("prepared and stream", func(t *testing.T) {
				sql := "SELECT id FROM " + table + " WHERE id = $1"
				stmt, err := client.Prepare(ctx, sql)
				if err != nil {
					t.Fatal(err)
				}
				if len(log.take()) != 0 {
					t.Error("Prepare reported")
				}
				if _, err := stmt.Execute(ctx, 1); err != nil {
					t.Fatal(err)
				}
				if e := onlyEvent(t, log.take()); e.SQL != sql || e.Kind != QueryKindExecute || e.ParamCount != 1 {
					t.Errorf("execute event: %+v", e)
				}
				visited := 0
				if _, err := client.QueryEach(ctx, "SELECT id FROM "+table, func(map[string]any) error { visited++; return nil }); err != nil {
					t.Fatal(err)
				}
				if e := onlyEvent(t, log.take()); e.Kind != QueryKindStream || e.RowCount != int64(visited) || e.Err != nil {
					t.Errorf("stream event: %+v (visited %d)", e, visited)
				}
				if _, err := stmt.ExecuteEach(ctx, func(map[string]any) error { return nil }, 1); err != nil {
					t.Fatal(err)
				}
				if e := onlyEvent(t, log.take()); e.Kind != QueryKindStream || e.SQL != sql {
					t.Errorf("execute each event: %+v", e)
				}
			})

			t.Run("ping not reported", func(t *testing.T) {
				if err := client.Ping(ctx); err != nil {
					t.Fatal(err)
				}
				if events := log.take(); len(events) != 0 {
					t.Errorf("ping reported: %+v", events)
				}
			})

			t.Run("listen unlisten", func(t *testing.T) {
				first, err := client.Listen(ctx, "obs_jobs", func(Notification) {})
				if err != nil {
					t.Fatal(err)
				}
				second, err := client.Listen(ctx, "obs_other", func(Notification) {})
				if err != nil {
					t.Fatal(err)
				}
				if err := first.Unlisten(ctx); err != nil {
					t.Fatal(err)
				}
				// The last subscription closes the connection: no UNLISTEN.
				if err := second.Unlisten(ctx); err != nil {
					t.Fatal(err)
				}
				events := log.take()
				var got []string
				for _, e := range events {
					got = append(got, string(e.Kind)+":"+e.SQL)
					if e.InTransaction || e.Err != nil || e.ParamCount != 0 {
						t.Errorf("listen event: %+v", e)
					}
				}
				want := `query:LISTEN "obs_jobs" query:LISTEN "obs_other" query:UNLISTEN "obs_jobs"`
				if strings.Join(got, " ") != want {
					t.Errorf("listen events:\n got %s\nwant %s", strings.Join(got, " "), want)
				}
			})

			t.Run("panicking observer", func(t *testing.T) {
				calls := 0
				panicky, err := New(ctx, s.config(protocol), WithQueryObserver(func(QueryEvent) {
					calls++
					panic("observer failure")
				}))
				if err != nil {
					t.Fatal(err)
				}
				defer panicky.Close(ctx)
				for i := 0; i < 2; i++ {
					res, err := panicky.Query(ctx, "SELECT 1 AS one")
					if err != nil || len(res.Rows) != 1 {
						t.Fatalf("query %d with panicking observer: %v", i, err)
					}
				}
				if calls != 2 {
					t.Errorf("observer calls %d", calls)
				}
			})

			t.Run("pool and transaction", func(t *testing.T) {
				plog := &eventLog{}
				pool, err := NewPoolWithOptions(ctx, s.config(protocol), PoolOptions{MaxConns: 2}, WithQueryObserver(plog.observe))
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				if _, err := pool.Query(ctx, "SELECT id FROM "+table); err != nil {
					t.Fatal(err)
				}
				if e := onlyEvent(t, plog.take()); e.Kind != QueryKindQuery || e.InTransaction {
					t.Errorf("pool event: %+v", e)
				}
				err = pool.WithTransaction(ctx, func(tx *Transaction) error {
					_, err := tx.Exec(ctx, "INSERT INTO "+table+" (id, label) VALUES ($1, $2)", 2, "tx")
					if err != nil {
						return err
					}
					return tx.Savepoint(ctx, func(tx *Transaction) error {
						_, err := tx.Query(ctx, "SELECT id FROM "+table)
						return err
					})
				})
				if err != nil {
					t.Fatal(err)
				}
				events := plog.take()
				var kinds []string
				for _, e := range events {
					kinds = append(kinds, string(e.Kind)+":"+strings.Fields(e.SQL)[0])
					if !e.InTransaction {
						t.Errorf("not in transaction: %+v", e)
					}
				}
				want := "transaction:BEGIN query:INSERT transaction:SAVEPOINT query:SELECT transaction:RELEASE transaction:COMMIT"
				if strings.Join(kinds, " ") != want {
					t.Errorf("transaction events:\n got %s\nwant %s", strings.Join(kinds, " "), want)
				}
				// A failing callback reports ROLLBACK.
				_ = pool.WithTransaction(ctx, func(tx *Transaction) error {
					_, err := tx.Query(ctx, "SELEC 1")
					return err
				})
				events = plog.take()
				if len(events) != 3 || events[1].Err == nil || events[2].SQL != "ROLLBACK" || events[2].Kind != QueryKindTransaction {
					t.Errorf("rollback events: %+v", events)
				}
			})

			t.Run("pool events after release", func(t *testing.T) {
				var pool *Pool
				var seen []string
				var failures []error
				inside := false
				observer := func(e QueryEvent) {
					// BEGIN and the statements inside a transaction fire while it is held.
					ending := e.SQL == "COMMIT" || e.SQL == "ROLLBACK"
					if inside || (e.InTransaction && !ending) {
						return
					}
					seen = append(seen, string(e.Kind)+":"+strings.Fields(e.SQL)[0])
					inside = true
					defer func() { inside = false }()
					qctx, qcancel := context.WithTimeout(ctx, 2*time.Second)
					defer qcancel()
					if _, err := pool.Query(qctx, "SELECT 1 AS one"); err != nil {
						failures = append(failures, err)
					}
				}
				var err error
				pool, err = NewPoolWithOptions(ctx, s.config(protocol), PoolOptions{MaxConns: 1}, WithQueryObserver(observer))
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				started := time.Now()
				if _, err := pool.Query(ctx, "SELECT 1 AS one"); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "UPDATE "+table+" SET label = $1 WHERE id = $2", "x", -1); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.QueryEach(ctx, "SELECT id FROM "+table, func(map[string]any) error { return nil }); err != nil {
					t.Fatal(err)
				}
				if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					_, err := tx.Query(ctx, "SELECT 1 AS one")
					return err
				}); err != nil {
					t.Fatal(err)
				}
				_ = pool.WithTransaction(ctx, func(tx *Transaction) error {
					_, err := tx.Query(ctx, "SELEC 1")
					return err
				})
				want := []string{"query:SELECT", "query:UPDATE", "stream:SELECT", "transaction:COMMIT", "transaction:ROLLBACK"}
				if protocol == "postgres" {
					if _, err := pool.CopyFrom(ctx, table, []string{"id", "label"}, CopyRows([][]any{{20, "p"}})); err != nil {
						t.Fatal(err)
					}
					if _, err := pool.CopyTo(ctx, table, func([]*string) error { return nil }); err != nil {
						t.Fatal(err)
					}
					want = append(want, "copy:COPY", "copy:COPY")
				}
				if len(failures) != 0 {
					t.Fatalf("observer could not use the pool: %v", failures)
				}
				if strings.Join(seen, " ") != strings.Join(want, " ") {
					t.Errorf("events:\n got %v\nwant %v", seen, want)
				}
				if elapsed := time.Since(started); elapsed > 2*time.Second {
					t.Errorf("waited for the pool: %s", elapsed)
				}
			})

			if protocol == "native" {
				return
			}
			t.Run("copy", func(t *testing.T) {
				n, err := client.CopyFrom(ctx, table, []string{"id", "label"}, CopyRows([][]any{{10, "a"}, {11, "b"}}))
				if err != nil || n != 2 {
					t.Fatalf("copy from: %d %v", n, err)
				}
				e := onlyEvent(t, log.take())
				if e.Kind != QueryKindCopy || e.RowCount != 2 || !strings.HasPrefix(e.SQL, "COPY ") || e.Err != nil {
					t.Errorf("copy from event: %+v", e)
				}
				n, err = client.CopyTo(ctx, table, func([]*string) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
				if e := onlyEvent(t, log.take()); e.Kind != QueryKindCopy || e.RowCount != n {
					t.Errorf("copy to event: %+v", e)
				}
				plog := &eventLog{}
				pool, err := NewPool(ctx, s.config(protocol), WithQueryObserver(plog.observe))
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
					_, err := tx.CopyFrom(ctx, table, []string{"id"}, CopyRows([][]any{{12}}))
					return err
				}); err != nil {
					t.Fatal(err)
				}
				events := plog.take()
				if len(events) != 3 || events[1].Kind != QueryKindCopy || !events[1].InTransaction || events[1].RowCount != 1 {
					t.Errorf("transaction copy events: %+v", events)
				}
			})
		})
	}
}
