package miracledb

// Contract tests of docs/guide/sdk-builder-schema-parity.md against the real
// server binary (MDB_SERVER_BIN), on both protocols: each protocol gets its
// own server with authentication, two writers, a tenant user and a
// tenant-scoped entity. Skipped without the binary unless MDB_REQUIRE_E2E=1.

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
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const parityE2ESchema = `
version: 1
entities:
  plan5:
    fields:
      id: { type: string, primary: true, required: true }
      tag: { type: string }
      val: { type: int64 }
    indexes:
      - name: plan5_tag_idx
        fields: [tag]
  payments:
    fields:
      id: { type: string, primary: true, required: true }
      country: { type: string }
      processor_response: { type: json }
  nullsort:
    fields:
      id: { type: string, primary: true, required: true }
      val: { type: int64 }
  hist:
    fields:
      id: { type: string, primary: true, required: true }
      val: { type: string }
      other: { type: string }
  wallets:
    fields:
      id: { type: string, primary: true, required: true }
      balance: { type: int64 }
  notes:
    tenant_scoped: true
    fields:
      id: { type: string, primary: true, required: true }
      tenant_id: { type: string, required: true }
      body: { type: string }
  shared_a:
    fields:
      id: { type: string, primary: true, required: true }
      code: { type: string }
  shared_b:
    fields:
      key: { type: string, primary: true, required: true }
      code: { type: int64 }
      extra: { type: string }
`

type parityServer struct {
	cmd        *exec.Cmd
	pgPort     int
	nativePort int
}

func parityBinary(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("MDB_SERVER_BIN")
	if bin == "" {
		if os.Getenv("MDB_REQUIRE_E2E") == "1" {
			t.Fatal("MDB_SERVER_BIN is required (MDB_REQUIRE_E2E=1)")
		}
		t.Skip("MDB_SERVER_BIN not set")
	}
	return bin
}

func runParityCLI(t *testing.T, bin, stdin string, args ...string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Stdin = strings.NewReader(stdin)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %v\n%s", args, err, out)
	}
}

func startParityServer(t *testing.T) *parityServer {
	t.Helper()
	bin := parityBinary(t)
	dir := t.TempDir()
	schema := filepath.Join(dir, "schema.yaml")
	if err := os.WriteFile(schema, []byte(parityE2ESchema), 0o600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data", "wal.log")
	runParityCLI(t, bin, "rootpw\n", "auth", "init-scram", "--data", data, "--username", "root")
	for _, user := range []string{"alice", "bob"} {
		runParityCLI(t, bin, user+"pw\n", "user", "add", "--data", data, "--username", user)
		runParityCLI(t, bin, "", "user", "grant", "--data", data, "--username", user, "--entity", "wallets", "--read", "--write", "--revert")
	}
	runParityCLI(t, bin, "davepw\n", "user", "add", "--data", data, "--username", "dave")
	runParityCLI(t, bin, "", "user", "grant", "--data", data, "--username", "dave", "--entity", "wallets", "--revert")
	runParityCLI(t, bin, "carolpw\n", "user", "add", "--data", data, "--username", "carol", "--tenant", "acme")
	runParityCLI(t, bin, "", "user", "grant", "--data", data, "--username", "carol", "--entity", "notes", "--read", "--write", "--revert")

	s := &parityServer{nativePort: freeTCPPort(t)}
	s.cmd = exec.Command(bin, "serve", "--host", "127.0.0.1", "--port", "0",
		"--native-port", strconv.Itoa(s.nativePort), "--data", data, "--schema", schema,
		"--require-auth", "--calibration", "report")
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

func (s *parityServer) config(protocol, user string) ConnectionConfig {
	port := s.pgPort
	if protocol == "native" {
		port = s.nativePort
	}
	return ConnectionConfig{
		Protocol: protocol, Host: "127.0.0.1", Port: uint16(port), SSLMode: "disable",
		User: user, Password: user + "pw", Database: "app", ConnectionTimeoutSeconds: 10,
	}
}

func (s *parityServer) connect(t *testing.T, protocol, user string) *Client {
	t.Helper()
	ctx := context.Background()
	db, err := New(ctx, s.config(protocol, user))
	if err != nil {
		t.Fatalf("%s connect as %s: %v", protocol, user, err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	return db
}

func requireSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var mdbErr *Error
	if !errors.As(err, &mdbErr) || mdbErr.Code != code {
		t.Fatalf("error = %v, want SQLSTATE %s", err, code)
	}
}

func resultIDs(t *testing.T, res *QueryResult, err error, column string) []string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		ids = append(ids, fmt.Sprint(row[column]))
	}
	return ids
}

func sortedIDs(t *testing.T, res *QueryResult, err error, column string) []string {
	ids := resultIDs(t, res, err, column)
	sort.Strings(ids)
	return ids
}

func showValue(t *testing.T, res *QueryResult, err error) string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || len(res.Fields) != 1 {
		t.Fatalf("SHOW returned %+v", res)
	}
	return fmt.Sprint(res.Rows[0][res.Fields[0].Name])
}

func TestE2EBuilderSchemaParity(t *testing.T) {
	for _, protocol := range []string{"postgres", "native"} {
		protocol := protocol
		t.Run(protocol, func(t *testing.T) {
			s := startParityServer(t)
			root := s.connect(t, protocol, "root")
			ctx := context.Background()
			for i := 1; i <= 5; i++ {
				tag := "y"
				if i <= 2 {
					tag = "x"
				}
				if _, err := root.Entity("plan5").Insert(ctx, map[string]any{"id": fmt.Sprintf("p%d", i), "tag": tag, "val": int64(i)}); err != nil {
					t.Fatal(err)
				}
			}
			t.Run("estimate", func(t *testing.T) { parityEstimate(t, root) })
			t.Run("guardrails", func(t *testing.T) { parityGuardrails(t, s, protocol) })
			t.Run("json_path", func(t *testing.T) { parityJSON(t, root) })
			t.Run("nulls_order", func(t *testing.T) { parityNulls(t, root) })
			t.Run("field_history", func(t *testing.T) { parityFieldHistory(t, s, protocol, root) })
			t.Run("revert", func(t *testing.T) { parityRevert(t, s, protocol, root) })
			t.Run("revert_preview", func(t *testing.T) { parityRevertPreview(t, s, protocol, root) })
			t.Run("describe", func(t *testing.T) { parityDescribe(t, s, protocol, root) })
		})
	}
}

func parityEstimate(t *testing.T, db *Client) {
	ctx := context.Background()
	plan, err := db.Entity("plan5").Estimate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if plan.PlanKind != "project" || plan.RowsScanned != 5 {
		t.Fatalf("plan = %+v", plan)
	}
	switch plan.Confidence {
	case "low", "medium", "high":
	default:
		t.Fatalf("confidence = %q", plan.Confidence)
	}
	seen := map[string]bool{}
	for _, metric := range plan.Raw {
		seen[metric.Metric] = true
	}
	for _, metric := range []string{"plan_kind", "access_path", "rows_scanned", "rows_returned", "bytes_read", "duration_ms", "cloud_cost_usd", "confidence"} {
		if !seen[metric] {
			t.Errorf("raw misses %s: %+v", metric, plan.Raw)
		}
	}
	if plan.RowsReturned == nil || *plan.RowsReturned != 5 || plan.BytesRead <= 0 {
		t.Errorf("typed metrics = %+v", plan)
	}

	bound := db.Entity("plan5").Where("tag", "x")
	got, err := bound.Get(ctx)
	if err != nil || len(got.Rows) != 2 {
		t.Fatalf("get = %+v %v", got, err)
	}
	indexed, err := bound.Estimate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := bound.Plan(ctx)
	if err != nil || len(raw.Rows) != len(indexed.Raw) {
		t.Fatalf("raw plan = %+v %v", raw, err)
	}
	if len(indexed.AccessPaths) == 0 || !strings.Contains(indexed.AccessPaths[0].Path, "plan5_tag_idx") {
		t.Fatalf("access paths = %+v", indexed.AccessPaths)
	}
	if indexed.AccessPaths[0].IndexState == "" {
		t.Errorf("index state missing: %+v", indexed.AccessPaths)
	}
}

func parityGuardrails(t *testing.T, s *parityServer, protocol string) {
	ctx := context.Background()
	db := s.connect(t, protocol, "root")
	scan := db.Entity("plan5")
	plan, err := scan.Estimate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if plan.DurationMs < 1 {
		t.Fatalf("estimated duration %d leaves no lower limit", plan.DurationMs)
	}
	if err := db.SetMaxQueryCost(ctx, strconv.FormatInt(plan.DurationMs-1, 10)); err != nil {
		t.Fatal(err)
	}
	_, err = scan.Get(ctx)
	requireSQLState(t, err, "54000")
	if err := db.ResetMaxQueryCost(ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := scan.Get(ctx); err != nil || len(res.Rows) != 5 {
		t.Fatalf("after reset: %+v %v", res, err)
	}
	if err := db.SetMaxQueryCostDuration(ctx, 0); err != nil {
		t.Fatal(err)
	}
	_, err = scan.Get(ctx)
	requireSQLState(t, err, "54000")
	if err := db.ResetMaxQueryCost(ctx); err != nil {
		t.Fatal(err)
	}

	if err := db.SetMaxBytesRead(ctx, "1 KB"); err != nil {
		t.Fatal(err)
	}
	res, err := db.Query(ctx, "SHOW miracle.max_bytes_read")
	if got := showValue(t, res, err); got != "1024" {
		t.Fatalf("max_bytes_read = %q", got)
	}
	if err := db.SetMaxBytesRead(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	_, err = scan.Get(ctx)
	requireSQLState(t, err, "54000")
	if err := db.ResetMaxBytesRead(ctx); err != nil {
		t.Fatal(err)
	}
	res, err = db.Query(ctx, "SHOW miracle.max_bytes_read")
	if got := showValue(t, res, err); got != "unlimited" {
		t.Fatalf("max_bytes_read after reset = %q", got)
	}

	if err := db.SetMaxTemporalWindow(ctx, "1s"); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	_, err = scan.History(now.Add(-time.Minute), now).Get(ctx)
	requireSQLState(t, err, "54000")
	if _, err := scan.History(now.Add(-500*time.Millisecond), now).Get(ctx); err != nil {
		t.Fatalf("window under one second: %v", err)
	}
	if err := db.ResetMaxTemporalWindow(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := scan.History(now.Add(-time.Minute), now).Get(ctx); err != nil {
		t.Fatalf("after reset: %v", err)
	}

	if err := db.SetStatementTimeout(ctx, "5s"); err != nil {
		t.Fatal(err)
	}
	res, err = db.Query(ctx, "SHOW statement_timeout")
	if got := showValue(t, res, err); got != "5000" {
		t.Fatalf("statement_timeout = %q", got)
	}
	if err := db.SetStatementTimeoutDuration(ctx, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := db.ResetStatementTimeout(ctx); err != nil {
		t.Fatal(err)
	}

	for _, input := range []string{"-1", "10 parsecs", "1.5s", "99999999999999999999"} {
		if err := db.SetMaxQueryCost(ctx, input); err == nil {
			t.Fatalf("%q accepted", input)
		}
	}
	if res, err := scan.Get(ctx); err != nil || len(res.Rows) != 5 {
		t.Fatalf("connection after refusals: %+v %v", res, err)
	}

	pool, err := NewPoolWithOptions(ctx, s.config(protocol, "root"), PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		if err := tx.SetMaxBytesRead(ctx, "1 KB"); err != nil {
			return err
		}
		res, err := tx.Query(ctx, "SHOW miracle.max_bytes_read")
		if got := showValue(t, res, err); got != "1024" {
			return fmt.Errorf("inside transaction: %q", got)
		}
		if err := tx.SetMaxTemporalWindowDuration(ctx, time.Second); err != nil {
			return err
		}
		if err := tx.SetMaxQueryCost(ctx, "1 min"); err != nil {
			return err
		}
		return tx.SetStatementTimeout(ctx, "30s")
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err = pool.Query(ctx, "SHOW miracle.max_bytes_read")
	if got := showValue(t, res, err); got != "unlimited" {
		t.Fatalf("after COMMIT: %q", got)
	}
	res, err = pool.Query(ctx, "SHOW miracle.max_temporal_window_ms")
	if got := showValue(t, res, err); got != "unlimited" {
		t.Fatalf("temporal window after COMMIT: %q", got)
	}

	// Clearing on a transaction handle is refused and sends nothing, so the
	// pooled connection (MaxConns 1) keeps no session change after COMMIT.
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		if err := tx.SetMaxBytesRead(ctx, "1 KB"); err != nil {
			return err
		}
		if err := tx.ResetMaxBytesRead(ctx); err != errTransactionGuardReset {
			return fmt.Errorf("transaction reset = %v", err)
		}
		res, err := tx.Query(ctx, "SHOW miracle.max_bytes_read")
		if got := showValue(t, res, err); got != "1024" {
			return fmt.Errorf("after refused reset: %q", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err = pool.Query(ctx, "SHOW miracle.max_bytes_read")
	if got := showValue(t, res, err); got != "unlimited" {
		t.Fatalf("next borrower sees %q", got)
	}
}

func parityJSON(t *testing.T, db *Client) {
	ctx := context.Background()
	payments := db.Entity("payments")
	for _, row := range []struct{ id, code, level string }{{"j1", "00", "a"}, {"j2", "05", "b"}, {"j3", "00", "b"}, {"j4", "51", "a"}} {
		doc := fmt.Sprintf(`{"response_code":%q,"detail":{"level":%q}}`, row.code, row.level)
		if _, err := db.Exec(ctx, "INSERT INTO payments (id, country, processor_response) VALUES ($1, 'FR', $2)", row.id, doc); err != nil {
			t.Fatal(err)
		}
	}
	res, err := payments.WhereJSON("processor_response.response_code", "00").Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"j1", "j3"}) {
		t.Fatalf("= 00: %v", got)
	}
	res, err = payments.WhereJSONOp("processor_response.response_code", "!=", "00").Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"j2", "j4"}) {
		t.Fatalf("!= 00: %v", got)
	}
	res, err = payments.WhereJSON("processor_response.detail.level", "b").Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"j2", "j3"}) {
		t.Fatalf("two levels: %v", got)
	}
	res, err = payments.Where("id", "j4").OrWhereJSON("processor_response.response_code", "00").Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"j1", "j3", "j4"}) {
		t.Fatalf("or: %v", got)
	}
	res, err = payments.WhereJSON("processor_response.response_code", "00").OrWhereJSONOp("processor_response.detail.level", "=", "a").Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"j1", "j3", "j4"}) {
		t.Fatalf("or op: %v", got)
	}
	for _, refused := range []Builder{
		payments.WhereJSON("processor_response", "00"),
		payments.WhereJSON("processor_response..x", "00"),
		payments.WhereJSON("processor_response.a'b", "00"),
		payments.WhereJSONOp("processor_response.response_code", "<", "00"),
		payments.WhereJSON("processor_response.response_code", nil),
		payments.WhereJSON("processor_response.response_code", []string{"00"}),
	} {
		if _, err := refused.Get(ctx); err == nil {
			t.Fatal("refused filter accepted")
		}
	}
}

func parityNulls(t *testing.T, db *Client) {
	ctx := context.Background()
	for id, val := range map[string]any{"n1": int64(1), "n2": int64(2), "n3": nil} {
		if _, err := db.Exec(ctx, "INSERT INTO nullsort (id, val) VALUES ($1, $2)", id, val); err != nil {
			t.Fatal(err)
		}
	}
	entity := db.Entity("nullsort")
	for _, tc := range []struct {
		b    Builder
		want []string
	}{
		{entity.OrderByNulls("val", "ASC", "FIRST"), []string{"n3", "n1", "n2"}},
		{entity.OrderByNulls("val", "desc", "last"), []string{"n2", "n1", "n3"}},
		{entity.OrderBy("val", "ASC"), []string{"n1", "n2", "n3"}},
		{entity.OrderBy("val", "DESC"), []string{"n3", "n2", "n1"}},
	} {
		res, err := tc.b.Get(ctx)
		if got := resultIDs(t, res, err, "id"); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("order = %v, want %v", got, tc.want)
		}
	}
	if _, err := entity.OrderByNulls("val", "ASC", "MIDDLE").Get(ctx); err != errInvalidBuilderNulls {
		t.Fatalf("MIDDLE = %v", err)
	}
}

func parityFieldHistory(t *testing.T, s *parityServer, protocol string, db *Client) {
	ctx := context.Background()
	hist := db.Entity("hist")
	if _, err := hist.Insert(ctx, map[string]any{"id": "k1", "val": "v1", "other": "o"}); err != nil {
		t.Fatal(err)
	}
	if _, err := hist.Insert(ctx, map[string]any{"id": "k2", "val": "w1", "other": "o"}); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"v2", "v3"} {
		waitNextMillisecond(t)
		if _, err := hist.Where("id", "k1").Update(ctx, map[string]any{"val": v}); err != nil {
			t.Fatal(err)
		}
	}
	waitNextMillisecond(t)
	check := func(b Builder) {
		t.Helper()
		res, err := b.FieldHistory(ctx, "val", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		var values []string
		for _, row := range res.Rows {
			if row["id"] != "k1" || len(row) != 2 {
				t.Fatalf("history row = %v", row)
			}
			values = append(values, fmt.Sprint(row["val"]))
		}
		sort.Strings(values)
		if !reflect.DeepEqual(values, []string{"v1", "v2", "v3"}) {
			t.Fatalf("history values = %v", values)
		}
	}
	check(hist.Where("id", "k1"))
	check(hist.Where("id", "k1").Select("other").OrderBy("other", "DESC").Limit(1).Offset(1))
	keyOnly, err := hist.Where("id", "k2").FieldHistory(ctx, "id", nil, nil)
	if err != nil || len(keyOnly.Rows) != 1 || len(keyOnly.Rows[0]) != 1 || keyOnly.Rows[0]["id"] != "k2" {
		t.Fatalf("key history = %+v %v", keyOnly, err)
	}
	if _, err := hist.FieldHistory(ctx, "Bad-Field", nil, nil); err != errInvalidBuilderIdentifier {
		t.Fatalf("invalid field = %v", err)
	}

	limited := s.connect(t, protocol, "root")
	if err := limited.SetMaxTemporalWindow(ctx, "1s"); err != nil {
		t.Fatal(err)
	}
	_, err = limited.Entity("hist").Where("id", "k1").FieldHistory(ctx, "val", nil, nil)
	requireSQLState(t, err, "54000")
	to := time.Now()
	from := to.Add(-900 * time.Millisecond)
	if _, err := limited.Entity("hist").Where("id", "k1").FieldHistory(ctx, "val", &from, &to); err != nil {
		t.Fatalf("explicit window: %v", err)
	}
}

func parityRevert(t *testing.T, s *parityServer, protocol string, root *Client) {
	ctx := context.Background()
	wallets := root.Entity("wallets")
	if _, err := wallets.Insert(ctx, map[string]any{"id": "w-before", "balance": int64(1)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	from := time.Now()
	waitNextMillisecond(t)
	for _, id := range []string{"w1", "w2"} {
		if _, err := wallets.Insert(ctx, map[string]any{"id": id, "balance": int64(2)}); err != nil {
			t.Fatal(err)
		}
	}
	waitNextMillisecond(t)
	to := time.Now()
	waitNextMillisecond(t)
	result, err := root.Revert("wallets").Between(from, to).Execute(ctx)
	if err != nil || result.Applied != 2 {
		t.Fatalf("revert = %+v %v", result, err)
	}
	res, err := wallets.Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"w-before"}) {
		t.Fatalf("after revert: %v", got)
	}

	alice := s.connect(t, protocol, "alice")
	bob := s.connect(t, protocol, "bob")
	waitNextMillisecond(t)
	from = time.Now()
	waitNextMillisecond(t)
	if _, err := alice.Entity("wallets").Insert(ctx, map[string]any{"id": "w-alice", "balance": int64(3)}); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.Entity("wallets").Insert(ctx, map[string]any{"id": "w-bob", "balance": int64(4)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	to = time.Now()
	waitNextMillisecond(t)
	result, err = root.Revert("wallets").Actor("alice").Between(from, to).Execute(ctx)
	if err != nil || result.Applied != 1 {
		t.Fatalf("actor revert = %+v %v", result, err)
	}
	res, err = wallets.Get(ctx)
	if got := sortedIDs(t, res, err, "id"); !reflect.DeepEqual(got, []string{"w-before", "w-bob"}) {
		t.Fatalf("after actor revert: %v", got)
	}

	pool, err := NewPool(ctx, s.config(protocol, "root"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	quoted := pool.Revert("wallets").Actor("o'neil").Between(from, to)
	sql, err := quoted.ToSQL()
	if err != nil || !strings.Contains(sql, "WHERE actor = 'o''neil' BETWEEN") {
		t.Fatalf("quoted sql = %q %v", sql, err)
	}
	if result, err := quoted.Execute(ctx); err != nil || result.Applied != 0 {
		t.Fatalf("quoted actor = %+v %v", result, err)
	}

	for _, refused := range []RevertBuilder{
		root.Revert("wallets"),
		root.Revert("wallets").Between(to, from),
		root.Revert("Wallets").Between(from, to),
		root.Revert("my-wallets").Between(from, to),
	} {
		if _, err := refused.Execute(ctx); err == nil {
			t.Fatal("refused REVERT accepted")
		}
	}

	carol := s.connect(t, protocol, "carol")
	if _, err := carol.Entity("notes").Insert(ctx, map[string]any{"id": "n1", "body": "x"}); err != nil {
		t.Fatal(err)
	}
	_, err = carol.Revert("notes").Between(from, time.Now()).Execute(ctx)
	requireSQLState(t, err, "0A000")
	if res, err := carol.Entity("notes").Get(ctx); err != nil || len(res.Rows) != 1 {
		t.Fatalf("carol after refusal: %+v %v", res, err)
	}
}

func previewSummary(p RevertPreview) []string {
	out := make([]string, 0, len(p.Rows))
	for _, row := range p.Rows {
		out = append(out, fmt.Sprintf("%s:%s:%v:%v", row.PrimaryKey, row.Action, row.Current["balance"], row.Restored["balance"]))
	}
	return out
}

func walletBalances(t *testing.T, db *Client) map[string]string {
	t.Helper()
	res, err := db.Entity("wallets").Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, row := range res.Rows {
		out[fmt.Sprint(row["id"])] = fmt.Sprint(row["balance"])
	}
	return out
}

func parityRevertPreview(t *testing.T, s *parityServer, protocol string, root *Client) {
	ctx := context.Background()
	wallets := root.Entity("wallets")
	for id, balance := range map[string]int64{"p-del": 20, "p-upd": 10} {
		if _, err := wallets.Insert(ctx, map[string]any{"id": id, "balance": balance}); err != nil {
			t.Fatal(err)
		}
	}
	waitNextMillisecond(t)
	from := time.Now()
	waitNextMillisecond(t)
	if _, err := wallets.Where("id", "p-upd").Update(ctx, map[string]any{"balance": int64(11)}); err != nil {
		t.Fatal(err)
	}
	if _, err := wallets.Where("id", "p-del").Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := wallets.Insert(ctx, map[string]any{"id": "p-new", "balance": int64(30)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	to := time.Now()
	waitNextMillisecond(t)

	builder := root.Revert("wallets").Between(from, to)
	before := walletBalances(t, root)
	preview, err := builder.Preview(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"p-del:restore:<nil>:20", "p-new:delete:30:<nil>", "p-upd:update:11:10"}
	if got := previewSummary(preview); preview.Count != 3 || !reflect.DeepEqual(got, want) {
		t.Fatalf("preview = %v (count %d), want %v", got, preview.Count, want)
	}
	if row := preview.Rows[2]; row.Current["id"] != "p-upd" || row.Restored["id"] != "p-upd" {
		t.Fatalf("update row = %+v", row)
	}
	if after := walletBalances(t, root); !reflect.DeepEqual(after, before) {
		t.Fatalf("preview changed data: %v -> %v", before, after)
	}

	sql, err := builder.PreviewSQL()
	if err != nil {
		t.Fatal(err)
	}
	if protocol == "postgres" {
		// Preview runs over Extended Query (pgx default); the same command
		// over Simple Query must return the same rows.
		simple, err := root.Query(ctx, sql, pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			t.Fatalf("simple query preview: %v", err)
		}
		decoded, err := decodeRevertPreview(simple)
		if err != nil || !reflect.DeepEqual(decoded, preview) || simple.RowCount != 3 {
			t.Fatalf("simple preview = %+v (tag %d) %v", decoded, simple.RowCount, err)
		}
	}

	pool, err := NewPool(ctx, s.config(protocol, "root"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if pooled, err := pool.Revert("wallets").Between(from, to).Preview(ctx); err != nil || !reflect.DeepEqual(pooled, preview) {
		t.Fatalf("pool preview = %+v %v", pooled, err)
	}
	err = pool.WithTransaction(ctx, func(tx *Transaction) error {
		_, err := tx.Query(ctx, sql)
		return err
	})
	requireSQLState(t, err, "0A000")

	dave := s.connect(t, protocol, "dave")
	_, err = dave.Revert("wallets").Between(from, to).Preview(ctx)
	requireSQLState(t, err, "42501")

	result, err := builder.Execute(ctx)
	if err != nil || result.Applied != preview.Count {
		t.Fatalf("execute = %+v %v, preview count %d", result, err, preview.Count)
	}
	balances := walletBalances(t, root)
	if _, ok := balances["p-new"]; ok || balances["p-del"] != "20" || balances["p-upd"] != "10" {
		t.Fatalf("after revert: %v", balances)
	}

	alice := s.connect(t, protocol, "alice")
	bob := s.connect(t, protocol, "bob")
	waitNextMillisecond(t)
	from = time.Now()
	waitNextMillisecond(t)
	if _, err := alice.Entity("wallets").Insert(ctx, map[string]any{"id": "p-alice", "balance": int64(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.Entity("wallets").Insert(ctx, map[string]any{"id": "p-bob", "balance": int64(6)}); err != nil {
		t.Fatal(err)
	}
	waitNextMillisecond(t)
	to = time.Now()
	waitNextMillisecond(t)
	scoped := alice.Revert("wallets").Actor("alice").Between(from, to)
	preview, err = scoped.Preview(ctx)
	if got := previewSummary(preview); err != nil || preview.Count != 1 || !reflect.DeepEqual(got, []string{"p-alice:delete:5:<nil>"}) {
		t.Fatalf("actor preview = %v %v", got, err)
	}
	result, err = scoped.Execute(ctx)
	if err != nil || result.Applied != preview.Count {
		t.Fatalf("actor execute = %+v %v", result, err)
	}
	// The REVERT's own tombstone is newer than the window: same conflict
	// refusal as Execute.
	_, err = scoped.Preview(ctx)
	requireSQLState(t, err, "40001")
}

func parityDescribe(t *testing.T, s *parityServer, protocol string, db *Client) {
	ctx := context.Background()
	entity, err := db.DescribeEntity(ctx, "shared_b")
	if err != nil || entity == nil || *entity != (SchemaEntity{Entity: "shared_b", Fields: 3, PrimaryKey: "key", TenantScoped: false}) {
		t.Fatalf("describe shared_b = %+v %v", entity, err)
	}
	notes, err := db.DescribeEntity(ctx, "notes")
	if err != nil || notes == nil || !notes.TenantScoped || notes.PrimaryKey != "id" || notes.Fields != 3 {
		t.Fatalf("describe notes = %+v %v", notes, err)
	}
	if absent, err := db.DescribeEntity(ctx, "missing_entity"); absent != nil || err != nil {
		t.Fatalf("absent = %+v %v", absent, err)
	}
	if _, err := db.DescribeEntity(ctx, "bad-name"); err == nil {
		t.Fatal("invalid name accepted")
	}
	fields, err := db.FindFields(ctx, "code")
	if err != nil || len(fields) != 2 {
		t.Fatalf("find code = %+v %v", fields, err)
	}
	byEntity := map[string]SchemaField{}
	for _, f := range fields {
		byEntity[f.Entity] = f
	}
	if byEntity["shared_a"].Field != "code" || byEntity["shared_b"].Field != "code" {
		t.Fatalf("fields = %+v", fields)
	}
	if none, err := db.FindFields(ctx, "no_such_field"); err != nil || none == nil || len(none) != 0 {
		t.Fatalf("unknown field = %#v %v", none, err)
	}
	pool, err := NewPool(ctx, s.config(protocol, "root"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pooled, err := pool.DescribeEntity(ctx, "shared_a")
	if err != nil || pooled == nil || pooled.Fields != 2 {
		t.Fatalf("pool describe = %+v %v", pooled, err)
	}
	pooledFields, err := pool.FindFields(ctx, "code")
	if err != nil || !reflect.DeepEqual(pooledFields, fields) {
		t.Fatalf("pool fields = %+v %v", pooledFields, err)
	}
}

const parityCLIBase = `version: 1
entities:
  customers:
    fields:
      id: { type: string, primary: true, required: true }
`

const parityCLINext = `version: 1
entities:
  customers:
    fields:
      id: { type: string, primary: true, required: true }
      nickname: { type: string }
`

func TestE2ESchemaCLIRunner(t *testing.T) {
	bin := parityBinary(t)
	ctx := context.Background()
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	read := func(path string) string {
		t.Helper()
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	base := write("base.yaml", parityCLIBase)
	next := write("next.yaml", parityCLINext)
	runner, err := NewSchemaCLIRunner(bin)
	if err != nil {
		t.Fatal(err)
	}

	plan, err := runner.Plan(ctx, next, SchemaPlanOptions{Current: base})
	if err != nil || !plan.Successful() || !strings.Contains(plan.Stdout, "nickname") {
		t.Fatalf("plan = %+v %v", plan, err)
	}

	catalog := write("catalog.yaml", parityCLIBase)
	ddl := write("add.sql", "ALTER TABLE customers ADD COLUMN nickname TEXT;\n")
	dry, err := runner.ApplyDDL(ctx, ddl, SchemaApplyOptions{Catalog: catalog, DryRun: true})
	if err != nil || !dry.Successful() || read(catalog) != parityCLIBase {
		t.Fatalf("dry run = %+v %v, catalog now %q", dry, err, read(catalog))
	}
	applied, err := runner.ApplyDDL(ctx, ddl, SchemaApplyOptions{Catalog: catalog})
	if err != nil || !applied.Successful() || !strings.Contains(read(catalog), "nickname") {
		t.Fatalf("apply-ddl = %+v %v", applied, err)
	}
	output := filepath.Join(dir, "applied.yaml")
	applyResult, err := runner.Apply(ctx, next, SchemaApplyOptions{Current: base, Output: output})
	if err != nil || !applyResult.Successful() || !strings.Contains(read(output), "nickname") {
		t.Fatalf("apply = %+v %v", applyResult, err)
	}
	failed, err := runner.ApplyDDL(ctx, write("bad.sql", "ALTER TABLE nowhere ADD COLUMN x TEXT;\n"), SchemaApplyOptions{Catalog: catalog})
	if err != nil || failed.Successful() || failed.Stderr == "" {
		t.Fatalf("failing apply-ddl = %+v %v", failed, err)
	}

	publisher := NewSchemaDDLPublisher(runner)
	schema := write("schema.yaml", parityCLIBase)
	lock := filepath.Join(dir, "schema.lock")
	mode := func(path string) os.FileMode {
		t.Helper()
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info.Mode().Perm()
	}
	if err := os.Chmod(schema, 0o640); err != nil {
		t.Fatal(err)
	}
	published, err := publisher.Publish(ctx, schema, []string{
		"ALTER TABLE customers ADD COLUMN nickname TEXT",
		"ALTER TABLE customers ADD COLUMN city TEXT",
	}, SchemaPublishOptions{Lock: lock})
	if err != nil || !published.Successful() {
		t.Fatalf("publish = %+v %v", published, err)
	}
	if content := read(schema); !strings.Contains(content, "nickname") || !strings.Contains(content, "city") {
		t.Fatalf("published schema = %s", content)
	}
	before := read(schema)
	rejected, err := publisher.Publish(ctx, schema, []string{
		"ALTER TABLE customers ADD COLUMN zip TEXT",
		"ALTER TABLE nowhere ADD COLUMN x TEXT",
	}, SchemaPublishOptions{})
	if err != nil || rejected.Successful() || !strings.Contains(rejected.Stderr, "failed at statement 2") {
		t.Fatalf("rejected publish = %+v %v", rejected, err)
	}
	if read(schema) != before {
		t.Fatal("failed publish changed the schema")
	}
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".miracledb-") {
			t.Fatalf("temporary file left: %s", entry.Name())
		}
	}

	adopted := filepath.Join(dir, "adopted.catalog.yaml")
	first, err := runner.Adopt(ctx, base, adopted, false)
	if err != nil || !first.Successful() || read(adopted) != parityCLIBase {
		t.Fatalf("adopt = %+v %v", first, err)
	}
	refused, err := runner.Adopt(ctx, next, adopted, false)
	if err != nil || refused.Successful() || !strings.Contains(refused.Stderr, "already exists") || read(adopted) != parityCLIBase {
		t.Fatalf("adopt over existing = %+v %v", refused, err)
	}
	forced, err := runner.Adopt(ctx, next, adopted, true)
	if err != nil || !forced.Successful() || read(adopted) != parityCLINext {
		t.Fatalf("forced adopt = %+v %v", forced, err)
	}
	if runtime.GOOS != "windows" && (mode(schema) != 0o640 || mode(adopted) != 0o644) {
		t.Fatalf("permissions: published %o, adopted %o", mode(schema), mode(adopted))
	}
	invalid := write("invalid.yaml", "version: 1\nentities:\n  bad:\n    nope: true\n")
	badAdopt, err := runner.Adopt(ctx, invalid, filepath.Join(dir, "never.yaml"), false)
	if err != nil || badAdopt.Successful() {
		t.Fatalf("invalid adopt = %+v %v", badAdopt, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "never.yaml")); !os.IsNotExist(err) {
		t.Fatal("invalid adopt wrote the catalog")
	}
}
