package miracledb

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestE2EQueryEachClientAndSingleConnectionPool(t *testing.T) {
	db, ctx := connectOrSkip(t)
	cfg := mdbTestConfig(t)
	cfg.ConnectionString = buildConnString(cfg) + " pool_max_conns=1"
	pool, err := NewPool(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	const prefix = "mdb-go-test-stream-"
	for i := 0; i < 3; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)", fmt.Sprintf("%s%d", prefix, i), "FR", 20+i); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = db.Exec(cleanup, "DELETE FROM customers WHERE id LIKE $1", prefix+"%")
	}()
	type reader interface {
		QueryEach(context.Context, string, func(map[string]any) error, ...any) (*QueryResult, error)
		Query(context.Context, string, ...any) (*QueryResult, error)
	}
	for name, source := range map[string]reader{"client": db, "pool": pool} {
		t.Run(name, func(t *testing.T) {
			queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// Reject invalid callback even for mutating SQL, before any rows are deleted.
			if _, err := source.QueryEach(queryCtx, "DELETE FROM customers WHERE id LIKE $1", nil, prefix+"%"); err == nil {
				t.Fatal("nil callback accepted")
			}
			seen := 0
			result, err := source.QueryEach(queryCtx, "SELECT * FROM customers WHERE id LIKE $1 ORDER BY id", func(row map[string]any) error {
				if row["id"] != fmt.Sprintf("%s%d", prefix, seen) {
					t.Fatal("wrong row/order")
				}
				seen++
				return nil
			}, prefix+"%")
			if err != nil || seen != 3 || result.Rows != nil || result.RowCount != 3 {
				t.Fatalf("iteration failed: %+v %v", result, err)
			}
			stop := errors.New("stop processing")
			calls := 0
			result, err = source.QueryEach(queryCtx, "SELECT * FROM customers WHERE id LIKE $1", func(map[string]any) error { calls++; return stop }, prefix+"%")
			if result != nil || !errors.Is(err, stop) || calls != 1 {
				t.Fatal("callback failure not propagated")
			}
			// max_conns=1 makes leaked cursors/connections observable as a timeout.
			if _, err := source.Query(queryCtx, "SELECT * FROM customers WHERE id LIKE $1", prefix+"%"); err != nil {
				t.Fatal(err)
			}
			result, err = source.QueryEach(queryCtx, "SELECT * FROM customers WHERE id = $1", func(map[string]any) error { t.Fatal("unexpected row"); return nil }, "mdb-go-test-missing-stream")
			if err != nil || result.RowCount != 0 || result.Rows != nil {
				t.Fatal("empty result contract failed")
			}
		})
	}
}

type streamingRows struct {
	pgx.Rows           // Unexpected driver calls fail the test rather than simulating them.
	next, total        int
	closed             bool
	valueErr, finalErr error
	beforeValues       func()
}

func TestExecuteEachRejectsUninitializedStatement(t *testing.T) {
	p := &PreparedStatement{}
	for _, visit := range []func(map[string]any) error{nil, func(map[string]any) error { t.Fatal("unexpected callback"); return nil }} {
		result, err := p.ExecuteEach(context.Background(), visit)
		var typed *Error
		if result != nil || !errors.As(err, &typed) {
			t.Fatal("expected typed failure before driver access")
		}
	}
}

func TestE2EPreparedExecuteEach(t *testing.T) {
	db, ctx := connectOrSkip(t)
	const id = "mdb-go-test-prepared-stream"
	if _, err := db.Exec(ctx, "INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)", id, "FR", 30); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = db.Exec(cleanup, "DELETE FROM customers WHERE id = $1", id)
	}()
	stmt, err := db.Prepare(ctx, "SELECT * FROM customers WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	mutation, err := db.Prepare(ctx, "DELETE FROM customers WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mutation.ExecuteEach(ctx, nil, id); err == nil {
		t.Fatal("nil callback accepted for mutation")
	}
	stop := errors.New("callback stopped")
	result, err := stmt.ExecuteEach(ctx, func(map[string]any) error { return stop }, id)
	if result != nil || !errors.Is(err, stop) {
		t.Fatal("callback cause not preserved")
	}
	// Wrong arity must be reported without consuming or invalidating the statement.
	if _, err := stmt.ExecuteEach(ctx, func(map[string]any) error { t.Fatal("unexpected callback"); return nil }); err == nil {
		t.Fatal("wrong arity accepted")
	}
	for _, key := range []string{id, "mdb-go-test-missing", id} {
		seen := 0
		result, err := stmt.ExecuteEach(ctx, func(row map[string]any) error {
			seen++
			if row["id"] != key {
				t.Fatal("bound parameter not respected")
			}
			return nil
		}, key)
		want := 0
		if key == id {
			want = 1
		}
		if err != nil || result.Rows != nil || result.RowCount != int64(want) || seen != want || result.Command != "SELECT" {
			t.Fatalf("unexpected prepared result: %+v %v, seen %d", result, err, seen)
		}
	}
	if _, err := db.Exec(ctx, "DELETE FROM customers WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatal(err)
	}
	result, err = stmt.ExecuteEach(ctx, func(map[string]any) error { t.Fatal("callback after close"); return nil }, id)
	var typed *Error
	if result != nil || !errors.As(err, &typed) {
		t.Fatal("closed connection should return typed error")
	}
}

func (r *streamingRows) Close() { r.closed = true }
func (r *streamingRows) FieldDescriptions() []pgconn.FieldDescription {
	return []pgconn.FieldDescription{{Name: "id", DataTypeOID: 23}}
}
func (r *streamingRows) Next() bool {
	if r.next == r.total {
		r.Close()
		return false
	}
	r.next++
	return true
}
func (r *streamingRows) Values() ([]any, error) {
	if r.beforeValues != nil {
		r.beforeValues()
	}
	return []any{r.next}, r.valueErr
}

func TestQueryEachCancellationDuringDecodeSkipsCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows := &streamingRows{total: 3, beforeValues: cancel}
	calls := 0
	result, err := visitRows(ctx, rows, func(map[string]any) error { calls++; return nil })
	if calls != 0 {
		t.Fatal("callback ran after cancellation was observable")
	}
	if result != nil || !errors.Is(err, context.Canceled) || !rows.closed || rows.next != 1 {
		t.Fatal("expected cancellation, closed cursor and no further reads")
	}
}

func TestQueryEachAlreadyCancelledSkipsReading(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rows := &streamingRows{total: 3}
	result, err := visitRows(ctx, rows, func(map[string]any) error { t.Fatal("unexpected callback"); return nil })
	if result != nil || !errors.Is(err, context.Canceled) || !rows.closed || rows.next != 0 {
		t.Fatal("cancelled context must not read rows")
	}
}
func (r *streamingRows) Err() error                    { return r.finalErr }
func (r *streamingRows) CommandTag() pgconn.CommandTag { return pgconn.NewCommandTag("SELECT 3") }

func TestQueryEachVisitsBeforeReadingNextRow(t *testing.T) {
	rows := &streamingRows{total: 3}
	var retained []map[string]any
	result, err := visitRows(context.Background(), rows, func(row map[string]any) error {
		if rows.next != len(retained)+1 {
			t.Fatal("rows read ahead of callback")
		}
		retained = append(retained, row)
		return nil
	})
	if err != nil || !rows.closed || result.Rows != nil || result.RowCount != 3 || result.Command != "SELECT" {
		t.Fatalf("unexpected result: %+v, %v", result, err)
	}
	if result.Fields[0].Name != "id" || result.Fields[0].TypeOID != 23 {
		t.Fatal("metadata lost")
	}
	for i, row := range retained {
		if row["id"] != i+1 {
			t.Fatal("row maps reused")
		}
	}
}

func TestQueryEachClosesOnFailures(t *testing.T) {
	for _, mode := range []string{"callback", "decode", "server", "cancel", "panic"} {
		t.Run(mode, func(t *testing.T) {
			cause := &pgconn.PgError{Code: "57014", Message: "test failure"}
			rows := &streamingRows{total: 3}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "decode" {
				rows.valueErr = cause
			}
			if mode == "server" {
				rows.finalErr = cause
			}
			calls := 0
			if mode == "panic" {
				defer func() {
					if recover() != cause || !rows.closed || calls != 1 {
						t.Fatal("panic cleanup failed")
					}
				}()
			}
			result, err := visitRows(ctx, rows, func(map[string]any) error {
				calls++
				switch mode {
				case "callback":
					return cause
				case "cancel":
					cancel()
				case "panic":
					panic(cause)
				}
				return nil
			})
			if !rows.closed || result != nil || err == nil {
				t.Fatal("failure must close and return no result")
			}
			if mode == "cancel" {
				if !errors.Is(err, context.Canceled) || calls != 1 {
					t.Fatal("cancellation not preserved")
				}
			} else {
				var typed *Error
				if !errors.Is(err, cause) || !errors.As(err, &typed) || typed.Code != "57014" {
					t.Fatal("cause/SQLSTATE lost")
				}
			}
			if mode == "callback" && calls != 1 {
				t.Fatal("callback failure did not stop iteration")
			}
			if mode == "decode" && calls != 0 {
				t.Fatal("invalid row reached callback")
			}
		})
	}
}

func TestQueryEachRejectsNilCallbackBeforeConnectionUse(t *testing.T) {
	client := &Client{}
	pool := &Pool{}
	for _, query := range []func(context.Context, string, func(map[string]any) error, ...any) (*QueryResult, error){client.QueryEach, pool.QueryEach} {
		result, err := query(context.Background(), "DELETE FROM customers", nil)
		var typed *Error
		if result != nil || !errors.As(err, &typed) || typed.Message != "QueryEach requires a non-nil callback" {
			t.Fatal("nil callback not rejected before I/O")
		}
	}
}
