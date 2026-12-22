package miracledb

// Native protocol parity against the real server binary
// (MDB_SERVER_BIN=/path/to/miracledb): the same statements through
// Protocol "postgres" (pgx) and "native" return the same rows (same Go
// values and types), fields, commands, row counts and SQLSTATE codes;
// pools, transactions and TLS with SCRAM work natively. Skipped without the
// binary unless MDB_REQUIRE_E2E=1.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const nativeParitySchema = `
version: 1
entities:
  typed:
    fields:
      id: { type: string, primary: true, required: true }
      i64: { type: int64 }
      i32: { type: int64, sql_type: integer }
      i16: { type: int64, sql_type: smallint }
      f64: { type: float64 }
      flag: { type: bool }
      blob: { type: bytes }
      doc: { type: json }
      at: { type: timestamp }
      day: { type: date }
      tags: { type: text_array }
      uid: { type: uuid }
      amount: { type: decimal }
      mail: { type: email_address }
      phone: { type: phone_e164 }
      country: { type: iso_country_code }
      price: { type: currency_amount }
      account: { type: iban }
      span: { type: interval }
`

type nativeServer struct {
	cmd        *exec.Cmd
	dir        string
	pgPort     int
	nativePort int
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func startNativeServer(t *testing.T, extra []string, password string) *nativeServer {
	t.Helper()
	bin := os.Getenv("MDB_SERVER_BIN")
	if bin == "" {
		if os.Getenv("MDB_REQUIRE_E2E") == "1" {
			t.Fatal("MDB_SERVER_BIN is required (MDB_REQUIRE_E2E=1)")
		}
		t.Skip("MDB_SERVER_BIN not set")
	}
	dir := t.TempDir()
	schema := filepath.Join(dir, "schema.yaml")
	if err := os.WriteFile(schema, []byte(nativeParitySchema), 0o600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data", "wal.log")
	if password != "" {
		init := exec.Command(bin, "auth", "init-scram", "--data", data, "--username", "root")
		init.Stdin = strings.NewReader(password + "\n")
		if out, err := init.CombinedOutput(); err != nil {
			t.Fatalf("init-scram: %v %s", err, out)
		}
	}
	s := &nativeServer{dir: dir, nativePort: freeTCPPort(t)}
	args := append([]string{
		"serve", "--host", "127.0.0.1", "--port", "0",
		"--native-port", fmt.Sprint(s.nativePort),
		"--data", data, "--schema", schema, "--calibration", "report",
	}, extra...)
	s.cmd = exec.Command(bin, args...)
	stderr, err := s.cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = s.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = s.cmd.Process.Kill()
			<-done
		}
	})
	ready := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stderr)
		native := false
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.Contains(line, "listening on") {
				continue
			}
			if strings.Contains(line, "native protocol") {
				native = true
			} else {
				addr := strings.Fields(strings.SplitN(line, "listening on", 2)[1])[0]
				_, port, _ := net.SplitHostPort(addr)
				fmt.Sscan(port, &s.pgPort)
			}
			if native && s.pgPort != 0 {
				ready <- nil
				for scanner.Scan() {
				}
				return
			}
		}
		ready <- errors.New("server exited before listening")
	}()
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("server did not start")
	}
	return s
}

func (s *nativeServer) config(protocol string) ConnectionConfig {
	port := s.pgPort
	if protocol == "native" {
		port = s.nativePort
	}
	return ConnectionConfig{
		Protocol: protocol, Host: "127.0.0.1", Port: uint16(port),
		User: "miracle", Database: "app", ConnectionTimeoutSeconds: 5,
	}
}

type observed struct {
	Result *QueryResult
	Code   string
}

func run(t *testing.T, s *nativeServer, protocol, sql string, args ...any) observed {
	t.Helper()
	ctx := context.Background()
	db, err := New(ctx, s.config(protocol))
	if err != nil {
		t.Fatalf("%s connect: %v", protocol, err)
	}
	defer db.Close(ctx)
	result, err := db.Query(ctx, sql, args...)
	if err != nil {
		var mdbErr *Error
		if !errors.As(err, &mdbErr) {
			t.Fatalf("%s: %v", protocol, err)
		}
		return observed{Code: mdbErr.Code}
	}
	return observed{Result: result}
}

func assertSame(t *testing.T, s *nativeServer, sql string, args ...any) {
	t.Helper()
	pg := run(t, s, "postgres", sql, args...)
	native := run(t, s, "native", sql, args...)
	if !reflect.DeepEqual(native, pg) {
		t.Errorf("%s\n pgwire: %s\n native: %s", sql, describe(pg), describe(native))
	}
}

func describe(o observed) string {
	if o.Result == nil {
		return "error " + o.Code
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s %d %v", o.Result.Command, o.Result.RowCount, o.Result.Fields)
	for _, row := range o.Result.Rows {
		for k, v := range row {
			fmt.Fprintf(&b, " %s=%#v(%T)", k, v, v)
		}
	}
	return b.String()
}

var paritySeed sync.Once

func seedParity(t *testing.T, s *nativeServer) {
	ctx := context.Background()
	db, err := New(ctx, s.config("postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO typed (id, i64, i32, i16, f64, flag, blob, doc, at, day, tags, uid, amount,
		  mail, phone, country, price, account, span) VALUES ('full', 9007199254740993, 2147483647,
		  -32768, 1.5, true, $1, '{"a": [1, 2], "b": null}', '2026-10-26T12:34:56.789123Z',
		  '2026-10-26', ARRAY['x', 'y z'], '6f1d2a3b-4c5d-4e6f-8a9b-0c1d2e3f4a5b', 12345.678,
		  'a@example.com', '+2250102030405', 'CI', '125000 XOF', 'FR7630006000011234567890189',
		  '1 year 2 mons 3 days 04:05:06.5')`, []any{[]byte{0xde, 0xad, 0xbe, 0xef}}},
		{"INSERT INTO typed (id) VALUES ('empty')", nil},
		{"INSERT INTO typed (id, at, day, f64) VALUES ('old', '1960-02-29T23:59:59.000001Z', '0001-01-01', -0.25)", nil},
	} {
		if _, err := db.Exec(ctx, stmt.sql, stmt.args...); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNativeParity(t *testing.T) {
	s := startNativeServer(t, nil, "")
	seedParity(t, s)
	t.Run("stored types", func(t *testing.T) {
		assertSame(t, s, "SELECT * FROM typed ORDER BY id")
		for _, id := range []string{"full", "empty", "old"} {
			assertSame(t, s, "SELECT * FROM typed WHERE id = $1", id)
		}
	})
	t.Run("expressions", func(t *testing.T) {
		assertSame(t, s, "SELECT 1 AS one, 2.5 AS two, 'x' AS three, true AS four, NULL AS five")
		assertSame(t, s, "SELECT count(*) AS n, sum(i64) AS s, avg(f64) AS a FROM typed")
	})
	t.Run("parameters and errors", func(t *testing.T) {
		at := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		for _, c := range []struct {
			sql  string
			args []any
		}{
			{"SELECT id FROM typed WHERE i64 = $1", []any{int64(9007199254740993)}},
			{"SELECT id FROM typed WHERE i32 = $1", []any{2147483647}},
			{"SELECT id FROM typed WHERE f64 = $1", []any{1.5}},
			{"SELECT id FROM typed WHERE flag = $1", []any{true}},
			{"SELECT id FROM typed WHERE country = $1", []any{"CI"}},
			{"SELECT id FROM typed WHERE at < $1 ORDER BY id", []any{at}},
			{"SELECT id FROM typed WHERE blob = $1", []any{[]byte{0xde, 0xad, 0xbe, 0xef}}},
			{"SELECT id FROM typed WHERE id = $1", []any{nil}},
			{"SELECT id FROM typed WHERE i64 = $1", []any{"not a number"}},
			{"SELECT * FROM missing_entity", nil},
			{"SELEC 1", nil},
		} {
			assertSame(t, s, c.sql, c.args...)
		}
	})
	t.Run("large narrow result", func(t *testing.T) {
		ctx := context.Background()
		db, err := New(ctx, s.config("postgres"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(ctx)
		values := make([]string, 300)
		for i := range values {
			values[i] = fmt.Sprintf("('n%d', 1)", i)
		}
		if _, err := db.Exec(ctx, "INSERT INTO typed (id, i16) VALUES "+strings.Join(values, ", ")); err != nil {
			t.Fatal(err)
		}
		defer db.Exec(ctx, "DELETE FROM typed WHERE id LIKE 'n%'")
		assertSame(t, s, "SELECT a.i16 AS v FROM typed a JOIN typed b ON a.i16 = b.i16 WHERE a.i16 = 1")
	})
	t.Run("client writes, transactions, prepare, stream", func(t *testing.T) {
		ctx := context.Background()
		db, err := New(ctx, s.config("native"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(ctx)
		inserted, err := db.Exec(ctx, "INSERT INTO typed (id, i64) VALUES ($1, $2)", "w-native", 1)
		if err != nil || inserted.Command != "INSERT" || inserted.RowCount != 1 {
			t.Fatalf("insert %+v %v", inserted, err)
		}
		if _, err := db.Exec(ctx, "BEGIN"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "DELETE FROM typed WHERE id = 'w-native'"); err != nil {
			t.Fatal(err)
		}
		if r, err := db.Exec(ctx, "ROLLBACK"); err != nil || r.Command != "ROLLBACK" {
			t.Fatal(r, err)
		}
		stmt, err := db.Prepare(ctx, "SELECT i64 FROM typed WHERE id = $1")
		if err != nil {
			t.Fatal(err)
		}
		if r, err := stmt.Execute(ctx, "w-native"); err != nil || len(r.Rows) != 1 || r.Rows[0]["i64"] != int64(1) {
			t.Fatalf("prepared %+v %v", r, err)
		}
		count := 0
		if _, err := db.QueryEach(ctx, "SELECT id FROM typed", func(map[string]any) error { count++; return nil }); err != nil || count == 0 {
			t.Fatalf("stream %d %v", count, err)
		}
		if err := db.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "DELETE FROM typed WHERE id = 'w-native'"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cancelled context then reuse", func(t *testing.T) {
		ctx := context.Background()
		db, err := New(ctx, s.config("native"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(ctx)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := db.Query(cancelled, "SELECT 1"); err == nil {
			t.Fatal("cancelled context accepted")
		}
		if r, err := db.Query(ctx, "SELECT 1 AS one"); err != nil || r.Rows[0]["one"] != int32(1) {
			t.Fatalf("after cancel %+v %v", r, err)
		}
	})
	t.Run("pool and transactions", func(t *testing.T) {
		ctx := context.Background()
		pool, err := NewPoolWithOptions(ctx, s.config("native"), PoolOptions{MaxConns: 3})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		var wg sync.WaitGroup
		errs := make(chan error, 20)
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				r, err := pool.Query(ctx, "SELECT $1::text AS n", fmt.Sprint(i))
				if err == nil && r.Rows[0]["n"] != fmt.Sprint(i) {
					err = fmt.Errorf("row %v", r.Rows)
				}
				errs <- err
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if stats := pool.Stats(); stats.MaxConns != 3 || stats.TotalConns > 3 || stats.AcquireCount < 20 {
			t.Fatalf("stats %+v", stats)
		}
		if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
			_, err := tx.Exec(ctx, "INSERT INTO typed (id) VALUES ('pool-tx')")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		abort := errors.New("abort")
		if err := pool.WithTransaction(ctx, func(tx *Transaction) error {
			if _, err := tx.Exec(ctx, "DELETE FROM typed WHERE id = 'pool-tx'"); err != nil {
				return err
			}
			return abort
		}); !errors.Is(err, abort) {
			t.Fatalf("rollback: %v", err)
		}
		if r, err := pool.Query(ctx, "SELECT id FROM typed WHERE id = 'pool-tx'"); err != nil || len(r.Rows) != 1 {
			t.Fatalf("kept %+v %v", r, err)
		}
		if _, err := pool.Exec(ctx, "DELETE FROM typed WHERE id = 'pool-tx'"); err != nil {
			t.Fatal(err)
		}
		if err := pool.Ping(ctx); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("streaming, early stop, uuid and json parameters", func(t *testing.T) {
		ctx := context.Background()
		db, err := New(ctx, s.config("native"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(ctx)
		values := make([]string, 300)
		for i := range values {
			values[i] = fmt.Sprintf("('s%d', 1)", i)
		}
		if _, err := db.Exec(ctx, "INSERT INTO typed (id, i16) VALUES "+strings.Join(values, ", ")); err != nil {
			t.Fatal(err)
		}
		defer db.Exec(ctx, "DELETE FROM typed WHERE id LIKE 's%'")
		seen := 0
		stop := errors.New("enough")
		_, err = db.QueryEach(ctx, "SELECT a.i16 AS v FROM typed a JOIN typed b ON a.i16 = b.i16 WHERE a.i16 = 1",
			func(map[string]any) error {
				seen++
				if seen == 1000 {
					return stop
				}
				return nil
			})
		if !errors.Is(err, stop) || seen != 1000 {
			t.Fatalf("early stop: %d %v", seen, err)
		}
		// The rest of the answer was cancelled and drained: the connection serves on.
		r, err := db.Query(ctx, "SELECT id FROM typed WHERE uid = $1",
			[16]byte{0x6f, 0x1d, 0x2a, 0x3b, 0x4c, 0x5d, 0x4e, 0x6f, 0x8a, 0x9b, 0x0c, 0x1d, 0x2e, 0x3f, 0x4a, 0x5b})
		if err != nil || len(r.Rows) != 1 {
			t.Fatalf("uuid param %+v %v", r, err)
		}
		if _, err := db.Exec(ctx, "UPDATE typed SET doc = $1 WHERE id = 'empty'", map[string]any{"k": 1}); err != nil {
			t.Fatalf("json param: %v", err)
		}
		if r, err := db.Query(ctx, "SELECT doc FROM typed WHERE id = 'empty'"); err != nil ||
			!reflect.DeepEqual(r.Rows[0]["doc"], map[string]any{"k": float64(1)}) {
			t.Fatalf("json round trip %+v %v", r, err)
		}
		if _, err := db.Exec(ctx, "UPDATE typed SET doc = NULL WHERE id = 'empty'"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("pool stays within MaxConns", func(t *testing.T) {
		ctx := context.Background()
		pool, err := NewPoolWithOptions(ctx, s.config("native"), PoolOptions{MaxConns: 2, MinConns: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = pool.Query(ctx, "SELECT 1 AS one")
			}()
		}
		wg.Wait()
		time.Sleep(100 * time.Millisecond)
		if stats := pool.Stats(); stats.TotalConns > 2 {
			t.Fatalf("stats %+v", stats)
		}
	})
	t.Run("refusals", func(t *testing.T) {
		ctx := context.Background()
		config := s.config("native")
		config.Port = uint16(freeTCPPort(t))
		if _, err := New(ctx, config); err == nil {
			t.Fatal("unreachable server accepted")
		}
		config = s.config("native")
		config.Host, config.SSLMode = "10.255.255.1", "disable"
		if _, err := New(ctx, config); err == nil || !strings.Contains(err.Error(), "requires TLS") {
			t.Fatalf("clear text off loopback: %v", err)
		}
		config.Protocol = "bogus"
		if _, err := New(ctx, config); err == nil {
			t.Fatal("unknown protocol accepted")
		}
	})
}

func TestNativeHandshakeHonoursCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close() // accepts and never answers HELLO
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(200 * time.Millisecond); cancel() }()
	port := listener.Addr().(*net.TCPAddr).Port
	started := time.Now()
	_, err = New(ctx, ConnectionConfig{Protocol: "native",
		ConnectionString: fmt.Sprintf("host=127.0.0.1 port=%d user=u sslmode=disable connect_timeout=0", port)})
	if err == nil || time.Since(started) > 3*time.Second {
		t.Fatalf("stalled handshake: %v after %v", err, time.Since(started))
	}
}

func TestNativeTLSScram(t *testing.T) {
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl missing")
	}
	certs := t.TempDir()
	cert, key := filepath.Join(certs, "cert.pem"), filepath.Join(certs, "key.pem")
	if out, err := exec.Command("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
		"ec_paramgen_curve:prime256v1", "-nodes", "-keyout", key, "-out", cert, "-days", "2",
		"-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1").CombinedOutput(); err != nil {
		t.Fatalf("openssl: %v %s", err, out)
	}
	s := startNativeServer(t, []string{"--require-auth", "--tls-cert", cert, "--tls-key", key}, "go-native-pw")
	dsn := func(extra string) string {
		return fmt.Sprintf("host=localhost port=%d user=root password=go-native-pw dbname=app sslmode=verify-full sslrootcert=%s connect_timeout=5 %s",
			s.nativePort, cert, extra)
	}
	ctx := context.Background()
	for _, binding := range []string{"", "channel_binding=prefer", "channel_binding=require", "channel_binding=disable"} {
		db, err := New(ctx, ConnectionConfig{Protocol: "native", ConnectionString: dsn(binding)})
		if err != nil {
			t.Fatalf("%q: %v", binding, err)
		}
		if _, err := db.Query(ctx, "SELECT 1 AS one"); err != nil {
			t.Fatalf("%q: %v", binding, err)
		}
		db.Close(ctx)
	}
	wrong := strings.Replace(dsn(""), "password=go-native-pw", "password=wrong", 1)
	_, err := New(ctx, ConnectionConfig{Protocol: "native", ConnectionString: wrong})
	var mdbErr *Error
	if !errors.As(err, &mdbErr) || mdbErr.Code != "28P01" {
		t.Fatalf("wrong password: %v", err)
	}
	untrusted := strings.Replace(dsn(""), "sslrootcert="+cert, "", 1)
	if _, err := New(ctx, ConnectionConfig{Protocol: "native", ConnectionString: untrusted}); err == nil {
		t.Fatal("untrusted certificate accepted")
	}
	pool, err := NewPool(ctx, ConnectionConfig{Protocol: "native", ConnectionString: dsn("pool_max_conns=2")})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Query(ctx, "SELECT 1 AS one"); err != nil {
		t.Fatal(err)
	}
}
