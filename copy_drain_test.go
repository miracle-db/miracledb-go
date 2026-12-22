package miracledb

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// fakeCopyOutBackend answers the startup, then every Query with a COPY OUT
// of rows followed, when fail is set, by an ErrorResponse (22012): a server
// failing while the client drains the rest after a visit error.
func fakeCopyOutBackend(t *testing.T, conn net.Conn, rows int, fail bool) {
	t.Helper()
	be := pgproto3.NewBackend(conn, conn)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return
	}
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: 2})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if be.Flush() != nil {
		return
	}
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.Query:
			be.Send(&pgproto3.CopyOutResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
			for i := 0; i < rows; i++ {
				be.Send(&pgproto3.CopyData{Data: []byte("1\n")})
			}
			if fail {
				be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22012", Message: "division by zero"})
				be.Send(&pgproto3.ReadyForQuery{TxStatus: 'E'})
			} else {
				be.Send(&pgproto3.CopyDone{})
				be.Send(&pgproto3.CommandComplete{CommandTag: []byte("COPY 3")})
				be.Send(&pgproto3.ReadyForQuery{TxStatus: 'T'})
			}
			if be.Flush() != nil {
				return
			}
		case *pgproto3.Terminate:
			return
		}
	}
}

func fakeCopyConnWith(t *testing.T, fail bool) *pgx.Conn {
	t.Helper()
	config, err := pgx.ParseConfig("host=127.0.0.1 port=1 user=u dbname=d sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go fakeCopyOutBackend(t, server, 3, fail)
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func fakeCopyConn(t *testing.T) *pgx.Conn { return fakeCopyConnWith(t, true) }
func okCopyConn(t *testing.T) *pgx.Conn   { return fakeCopyConnWith(t, false) }

type fakeCopyDriver struct{ conn *pgx.Conn }

func (d fakeCopyDriver) Conn() *pgx.Conn { return d.conn }
func (d fakeCopyDriver) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return d.conn.Query(ctx, sql, args...)
}
func (d fakeCopyDriver) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return d.conn.Exec(ctx, sql, args...)
}
func (d fakeCopyDriver) Commit(context.Context) error   { return nil }
func (d fakeCopyDriver) Rollback(context.Context) error { return nil }

func TestCopyToServerErrorDuringDrainFailsTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stop := errors.New("visitor stop")

	// copyTo itself: the visitor's error is returned, the server's is kept.
	visited := 0
	_, err, serverErr := copyTo(ctx, fakeCopyConn(t).PgConn(), "COPY x TO STDOUT", func([]*string) error {
		visited++
		return stop
	})
	if !errors.Is(err, stop) || visited != 1 {
		t.Fatalf("err %v after %d rows", err, visited)
	}
	var e *Error
	if !errors.As(serverErr, &e) || e.Code != "22012" {
		t.Fatalf("server error during drain: %v", serverErr)
	}

	// Transaction.CopyTo: same error for the caller, transaction failed.
	tx := &Transaction{driver: fakeCopyDriver{conn: fakeCopyConn(t)}, active: true}
	_, err = tx.CopyTo(ctx, "x", func([]*string) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatalf("tx CopyTo: %v", err)
	}
	if tx.failure == nil || !errors.As(tx.failure, &e) || e.Code != "22012" {
		t.Fatalf("transaction not marked failed: %v", tx.failure)
	}

	// A visitor error with no server error leaves the transaction clean.
	if _, err, serverErr := copyTo(ctx, okCopyConn(t).PgConn(), "COPY x TO STDOUT", func([]*string) error { return stop }); !errors.Is(err, stop) || serverErr != nil {
		t.Fatalf("visitor-only error: %v / %v", err, serverErr)
	}
}

// fakeCopyInBackend answers every Query with a COPY IN, reports an error as
// soon as the first CopyData arrives (the source then blocks), then waits
// for CopyDone / CopyFail before ReadyForQuery, like PostgreSQL.
func fakeCopyInBackend(conn net.Conn, gotData chan<- struct{}) {
	be := pgproto3.NewBackend(conn, conn)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return
	}
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: 2})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if be.Flush() != nil {
		return
	}
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.Query:
			be.Send(&pgproto3.CopyInResponse{OverallFormat: 0, ColumnFormatCodes: []uint16{0}})
			if be.Flush() != nil {
				return
			}
			errorSent := false
			for {
				m, err := be.Receive()
				if err != nil {
					return
				}
				switch m.(type) {
				case *pgproto3.CopyData:
					if !errorSent {
						errorSent = true
						gotData <- struct{}{}
						be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22P02", Message: "invalid input syntax for type integer"})
						if be.Flush() != nil {
							return
						}
					}
					continue
				case *pgproto3.CopyDone, *pgproto3.CopyFail:
				default:
					continue
				}
				break
			}
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			if be.Flush() != nil {
				return
			}
		case *pgproto3.Terminate:
			return
		}
	}
}

func TestCopyFromStopsOnServerErrorWithBlockedSource(t *testing.T) {
	config, err := pgx.ParseConfig("host=127.0.0.1 port=1 user=u dbname=d sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	gotData := make(chan struct{}, 1)
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go fakeCopyInBackend(server, gotData)
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	block := make(chan struct{})
	defer close(block)
	start := time.Now()
	// One small row, far below a 64 KiB batch, then the source blocks: the
	// row must still reach the server, and its error must end CopyFrom.
	_, err = copyFrom(ctx, conn.PgConn(), "COPY t (id) FROM STDIN", []string{"id"}, &blockingSource{rows: [][]any{{"x"}}, block: block})
	select {
	case <-gotData:
	default:
		t.Fatal("the row was never sent while the source blocked")
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != "22P02" {
		t.Fatalf("CopyFrom: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("CopyFrom returned after %v", elapsed)
	}
	if conn.PgConn().IsClosed() {
		t.Fatal("connection closed")
	}
}
