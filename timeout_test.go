package miracledb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// timeoutWireServer implements only startup and simple queries. It records the
// wire boundary, so tests cannot pass merely because a config field was set.
type timeoutWireServer struct {
	listener    net.Listener
	wg          sync.WaitGroup
	mu          sync.Mutex
	connections []net.Conn
	queries     []string
	startups    []map[string]string
	reject      bool
}

func newTimeoutWireServer(t *testing.T, reject bool) *timeoutWireServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &timeoutWireServer{listener: listener, reject: reject}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.connections = append(s.connections, conn)
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				backend := pgproto3.NewBackend(conn, conn)
				startup, err := backend.ReceiveStartupMessage()
				if err != nil {
					return
				}
				message, ok := startup.(*pgproto3.StartupMessage)
				if !ok {
					t.Errorf("unexpected startup %T", startup)
					return
				}
				s.mu.Lock()
				s.startups = append(s.startups, message.Parameters)
				s.mu.Unlock()
				backend.Send(&pgproto3.AuthenticationOk{})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if backend.Flush() != nil {
					return
				}
				for {
					message, err := backend.Receive()
					if err != nil {
						return
					}
					switch message := message.(type) {
					case *pgproto3.Terminate:
						return
					case *pgproto3.Query:
						s.mu.Lock()
						s.queries = append(s.queries, message.String)
						s.mu.Unlock()
						if s.reject {
							backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "22023", Message: "timeout policy rejected"})
						} else {
							backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SET")})
						}
						backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
						if backend.Flush() != nil {
							return
						}
					default:
						t.Errorf("unexpected wire message %T", message)
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		s.mu.Lock()
		for _, conn := range s.connections {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *timeoutWireServer) config(millis int) ConnectionConfig {
	return ConnectionConfig{
		ConnectionString:       fmt.Sprintf("postgresql://test:p%%20ass@%s/test?sslmode=disable&options=-c%%20statement_timeout%%3D999&application_name=timeout-test", s.listener.Addr()),
		StatementTimeoutMillis: millis,
	}
}

func TestStatementTimeoutWireOverrideAndZero(t *testing.T) {
	for _, millis := range []int{0, 1234} {
		t.Run(fmt.Sprint(millis), func(t *testing.T) {
			s := newTimeoutWireServer(t, false)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := New(ctx, s.config(millis))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(ctx)
			s.mu.Lock()
			defer s.mu.Unlock()
			var want []string
			if millis > 0 {
				want = []string{"SET statement_timeout = 1234"}
			}
			if !reflect.DeepEqual(s.queries, want) {
				t.Fatalf("wire queries = %v, want %v", s.queries, want)
			}
			if len(s.startups) != 1 || s.startups[0]["options"] != "-c statement_timeout=999" || s.startups[0]["application_name"] != "timeout-test" {
				t.Fatalf("DSN startup parameters changed: %v", s.startups)
			}
		})
	}
}

func TestStatementTimeoutRejectedBeforeUserQuery(t *testing.T) {
	for _, pooled := range []bool{false, true} {
		t.Run(fmt.Sprintf("pool=%v", pooled), func(t *testing.T) {
			s := newTimeoutWireServer(t, true)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var err error
			if pooled {
				var pool *Pool
				pool, err = NewPool(ctx, s.config(2345))
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				_, err = pool.Query(ctx, "SELECT 'must not reach server'")
			} else {
				var client *Client
				client, err = New(ctx, s.config(2345))
				if client != nil {
					defer client.Close(ctx)
					t.Fatal("failed setup published client")
				}
			}
			var sdkError *Error
			var serverError *pgconn.PgError
			if !errors.As(err, &sdkError) || sdkError.Code != "22023" || !errors.As(err, &serverError) || serverError.Message != "timeout policy rejected" {
				t.Fatalf("lost setup error metadata/cause: %v", err)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if !reflect.DeepEqual(s.queries, []string{"SET statement_timeout = 2345"}) {
				t.Fatalf("unexpected queries after rejected setup: %v", s.queries)
			}
		})
	}
}

func TestStatementTimeoutNegativeRejectedBeforeConnect(t *testing.T) {
	s := newTimeoutWireServer(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if client, err := New(ctx, s.config(-1)); err == nil || client != nil {
		t.Fatalf("New = %v, %v", client, err)
	}
	if pool, err := NewPool(ctx, s.config(-1)); err == nil || pool != nil {
		t.Fatalf("NewPool = %v, %v", pool, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.connections) != 0 {
		t.Fatal("negative timeout opened a connection")
	}
}

func TestStatementTimeoutPreservesPreviousHook(t *testing.T) {
	for _, millis := range []int{0, 1} {
		t.Run(fmt.Sprint(millis), func(t *testing.T) {
			s := newTimeoutWireServer(t, false)
			config, err := pgx.ParseConfig(s.config(millis).ConnectionString)
			if err != nil {
				t.Fatal(err)
			}
			cause := errors.New("previous callback rejected connection")
			called := false
			config.AfterConnect = func(context.Context, *pgconn.PgConn) error { called = true; return cause }
			if err := configureStatementTimeout(config, millis); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, err := pgx.ConnectConfig(ctx, config)
			if conn != nil {
				defer conn.Close(ctx)
				t.Fatal("failed callback published connection")
			}
			if !called || !errors.Is(err, cause) {
				t.Fatalf("previous callback lost: called=%v, err=%v", called, err)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.queries) != 0 {
				t.Fatalf("SQL sent after previous hook failed: %v", s.queries)
			}
		})
	}
}

func TestStatementTimeoutRunsAfterPreviousHook(t *testing.T) {
	s := newTimeoutWireServer(t, false)
	config, err := pgx.ParseConfig(s.config(42).ConnectionString)
	if err != nil {
		t.Fatal(err)
	}
	config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		_, err := conn.Exec(ctx, "SET application_name = 'previous-hook'").ReadAll()
		return err
	}
	if err := configureStatementTimeout(config, 42); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	want := []string{"SET application_name = 'previous-hook'", "SET statement_timeout = 42"}
	if !reflect.DeepEqual(s.queries, want) {
		t.Fatalf("callback order = %v, want %v", s.queries, want)
	}
}
