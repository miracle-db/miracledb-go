package miracledb

// Unit tests of docs/guide/sdk-errors-notify-copy.md: COPY text escaping
// and decoding, identifier and channel validation, the retryable rule and
// the error fields, the native refusal of COPY. No server.

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCopyTextEscaping(t *testing.T) {
	cases := []struct {
		value any
		want  string
	}{
		{nil, `\N`},
		{"plain", "plain"},
		{"a\tb", `a\tb`},
		{"line1\nline2", `line1\nline2`},
		{"cr\r", `cr\r`},
		{`back\slash`, `back\\slash`},
		{`\N`, `\\N`}, // the text "\N" is not NULL
		{"", ""},
		{"é ü ✓", "é ü ✓"},
		{[]byte{0xde, 0xad}, `\\xdead`},
		{[]byte(nil), `\N`},
		{true, "t"},
		{false, "f"},
		{int64(-42), "-42"},
		{uint8(7), "7"},
		{1.5, "1.5"},
		{math.NaN(), "NaN"},
		{math.Inf(1), "Infinity"},
		{math.Inf(-1), "-Infinity"},
		{time.Date(2026, 1, 2, 3, 4, 5, 600000000, time.UTC), "2026-01-02 03:04:05.6Z"},
		// A non-UTC time keeps its offset: never the client's local zone.
		{time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 5*3600+30*60)), "2026-01-02 03:04:05+05:30"},
		{time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("y", -7*3600)), "2026-01-02 03:04:05-07:00"},
		{(*string)(nil), `\N`},
		{ptr("p\tq"), `p\tq`},
	}
	for _, c := range cases {
		got, err := appendCopyValue(nil, c.value)
		if err != nil || string(got) != c.want {
			t.Errorf("%#v: got %q, %v; want %q", c.value, got, err, c.want)
		}
	}
	if _, err := appendCopyValue(nil, "nul\x00byte"); err == nil {
		t.Error("NUL byte accepted")
	}
	_, err := appendCopyValue(nil, struct{ secret string }{"hunter2"})
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("unsupported value: %v", err)
	}
	line, err := encodeCopyRow(nil, []any{1, nil, "x\ty"}, []string{"a", "b", "c"})
	if err != nil || string(line) != "1\t\\N\tx\\ty\n" {
		t.Errorf("row: %q %v", line, err)
	}
	if _, err := encodeCopyRow(nil, []any{1}, []string{"a", "b"}); err == nil {
		t.Error("short row accepted")
	}
}

func ptr[T any](v T) *T { return &v }

func TestCopyTextRoundTrip(t *testing.T) {
	values := []any{nil, "", `\`, `\\N`, "\t\n\r", "mixed \\ tab\t nl\n end", "日本"}
	line, err := encodeCopyRow(nil, values, make([]string, len(values)))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(line), "\n") != 1 || strings.Count(string(line), "\t") != len(values)-1 {
		t.Fatalf("raw separators inside values: %q", line)
	}
	fields := decodeCopyLine(line[:len(line)-1])
	if len(fields) != len(values) {
		t.Fatalf("%d fields", len(fields))
	}
	for i, value := range values {
		if value == nil {
			if fields[i] != nil {
				t.Errorf("field %d: want NULL, got %q", i, *fields[i])
			}
			continue
		}
		if fields[i] == nil || *fields[i] != value.(string) {
			t.Errorf("field %d: got %v, want %q", i, fields[i], value)
		}
	}
	if got := unescapeCopyText([]byte(`\101\x42\b\f\v\q`)); got != "AB\b\f\vq" {
		t.Errorf("octal/hex/other escapes: %q", got)
	}
}

func TestCopyLineWriterSplitsAndStops(t *testing.T) {
	var rows [][]*string
	w := &copyLineWriter{visit: func(row []*string) error {
		rows = append(rows, row)
		if len(rows) == 2 {
			return errors.New("stop")
		}
		return nil
	}}
	for _, chunk := range []string{"a\tb", "\nc\t\\N\nd", "\te\n"} {
		if n, err := w.Write([]byte(chunk)); err != nil || n != len(chunk) {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	w.flush()
	if len(rows) != 2 || *rows[0][1] != "b" || rows[1][1] != nil || w.err == nil {
		t.Fatalf("rows %v err %v", rows, w.err)
	}
}

func TestCopyStatements(t *testing.T) {
	sql, err := copyFromSQL("items", []string{"id", "label"})
	if err != nil || sql != `COPY "items" ("id", "label") FROM STDIN` {
		t.Fatalf("%q %v", sql, err)
	}
	for _, bad := range [][2]any{{"Items", []string{"id"}}, {"items", []string{}}, {"items", []string{"id; drop"}}, {`it"ems`, []string{"id"}}} {
		if _, err := copyFromSQL(bad[0].(string), bad[1].([]string)); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
	if sql, _ := copyToSQL("items"); sql != `COPY "items" TO STDOUT` {
		t.Errorf("table: %q", sql)
	}
	if sql, _ := copyToSQL(" SELECT 1 "); sql != `COPY (SELECT 1) TO STDOUT` {
		t.Errorf("query: %q", sql)
	}
	if _, err := copyToSQL("  "); err == nil {
		t.Error("empty source accepted")
	}
}

func TestCopyNeedsPostgresOnNative(t *testing.T) {
	ctx := context.Background()
	native := &nativeConn{} // never used: nothing may be sent
	client := &Client{native: native}
	pool := &Pool{native: &nativePool{}}
	visit := func([]*string) error { return nil }
	errs := []error{}
	_, err := client.CopyFrom(ctx, "t", []string{"a"}, CopyRows(nil))
	errs = append(errs, err)
	_, err = client.CopyTo(ctx, "t", visit)
	errs = append(errs, err)
	_, err = pool.CopyFrom(ctx, "t", []string{"a"}, CopyRows(nil))
	errs = append(errs, err)
	_, err = pool.CopyTo(ctx, "t", visit)
	errs = append(errs, err)
	for i, err := range errs {
		var mdbErr *Error
		if !errors.As(err, &mdbErr) || mdbErr.Code != "0A000" || !strings.Contains(mdbErr.Message, "PostgreSQL protocol") {
			t.Errorf("call %d: %v", i, err)
		}
	}
}

func TestCopyRowsSource(t *testing.T) {
	var _ CopySource = pgx.CopyFromRows(nil) // pgx sources are accepted
	src := CopyRows([][]any{{1}, {2}})
	n := 0
	for src.Next() {
		if _, err := src.Values(); err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 2 || src.Err() != nil {
		t.Fatal(n, src.Err())
	}
}

func TestChannelValidation(t *testing.T) {
	for _, ok := range []string{"a", "_x", "Orders_2", strings.Repeat("c", 63)} {
		if !validChannel(ok) {
			t.Errorf("refused %q", ok)
		}
	}
	for _, bad := range []string{"", "1abc", "a-b", "a b", `a"b`, "é", "a;UNLISTEN", strings.Repeat("c", 64)} {
		if validChannel(bad) {
			t.Errorf("accepted %q", bad)
		}
	}
	if channelSQL("Orders") != `"Orders"` {
		t.Errorf("channel SQL %s", channelSQL("Orders"))
	}
	// Refused before any SQL: these clients have no connection at all.
	ctx := context.Background()
	client := &Client{}
	pool := &Pool{}
	cb := func(Notification) {}
	checks := []error{}
	_, err := client.Listen(ctx, "bad-name", cb)
	checks = append(checks, err)
	checks = append(checks, client.Notify(ctx, "bad name", "x"))
	_, err = pool.Listen(ctx, "1x", cb)
	checks = append(checks, err)
	checks = append(checks, pool.Notify(ctx, "", "x"))
	for i, err := range checks {
		if err != errInvalidChannel {
			t.Errorf("check %d: %v", i, err)
		}
	}
	if _, err := client.Listen(ctx, "ok", nil); err == nil {
		t.Error("nil callback accepted")
	}
}

func TestRetryableRule(t *testing.T) {
	cases := []struct {
		code, message string
		want          bool
	}{
		{"40001", "could not serialize access", true},
		{"40P01", "deadlock detected", true},
		{"55P03", "lock not available", true},
		{"53300", "too many connections", true},
		{"53400", "admission saturated", true},
		{"57014", "canceling statement due to statement timeout (limit: 10ms)", true},
		{"57014", "canceling statement due to user request", false},
		{"23505", "duplicate key", false},
		{"42P01", "relation does not exist", false},
		{"", "", false},
	}
	for _, c := range cases {
		if got := retryableSQLState(c.code, c.message); got != c.want {
			t.Errorf("%s %q: %v", c.code, c.message, got)
		}
	}
}

func TestErrorFields(t *testing.T) {
	pgErr := &pgconn.PgError{
		Severity: "ERROR", Code: "23505", Message: "duplicate value", Detail: "Key (n)=(1) already exists.",
		Hint: "use another", ConstraintName: "ct_n_key", TableName: "ct", ColumnName: "n",
	}
	err := wrapPgError("executing statement", pgErr)
	if err.Code != "23505" || err.SQLState() != "23505" || err.ServerMessage != "duplicate value" ||
		err.Detail != pgErr.Detail || err.Hint != "use another" || err.Severity != "ERROR" ||
		err.Constraint != "ct_n_key" || err.Table != "ct" || err.Column != "n" || err.Retryable {
		t.Fatalf("%+v", err)
	}
	if !errors.Is(err, pgErr) {
		t.Fatal("cause lost")
	}
	// Re-wrapped SDK errors keep their fields (callback returning one).
	again := wrapPgError("visiting row", err)
	if again.Code != "23505" || again.Constraint != "ct_n_key" {
		t.Fatalf("%+v", again)
	}
	if wrapPgError("x", &pgconn.PgError{Code: "40001"}).Retryable != true {
		t.Fatal("40001 not retryable")
	}
	// Native: the ERROR frame's retryable wins over the SQLSTATE rule.
	frame := pgError(map[string]any{
		"sqlstate": "57014", "severity": "ERROR", "message": "canceling statement due to user request",
		"detail": "d", "hint": "h", "retryable": true,
	})
	native := wrapPgError("executing query", frame)
	if native.Code != "57014" || !native.Retryable || native.Detail != "d" || native.Hint != "h" || native.Severity != "ERROR" {
		t.Fatalf("%+v", native)
	}
	var asPg *pgconn.PgError
	if !errors.As(frame, &asPg) || asPg.Code != "57014" {
		t.Fatal("native error is not a *pgconn.PgError through errors.As")
	}
	noFlag := wrapPgError("x", pgError(map[string]any{"sqlstate": "40001", "message": "m"}))
	if !noFlag.Retryable {
		t.Fatal("frame without retryable falls back to the rule")
	}
	if wrapPgError("x", errors.New("io")).Retryable {
		t.Fatal("client error retryable")
	}
}
