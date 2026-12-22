package miracledb

// Tests unit du SDK Go MiracleDB (sans serveur).
// Pour les tests E2E avec un serveur local, voir e2e_test.go.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestConfigErrorsDoNotExposeConnectionSecrets(t *testing.T) {
	for name, dsn := range map[string]string{
		"uri query":     "postgres://localhost/app?password=fixture-secret&connect_timeout=invalid",
		"uri userinfo":  "postgres://user:fixture-secret@localhost/app?connect_timeout=invalid",
		"keyword":       "host=localhost password='fixture-secret' connect_timeout=invalid",
		"invalid value": "host=localhost sslmode=fixture-secret",
	} {
		t.Run(name, func(t *testing.T) {
			config := ConnectionConfig{ConnectionString: dsn}
			client, clientErr := New(context.Background(), config)
			pool, poolErr := NewPool(context.Background(), config)
			if client != nil || pool != nil {
				t.Fatal("invalid config must not return a usable client or pool")
			}
			for _, err := range []error{clientErr, poolErr} {
				var typed *Error
				if !errors.As(err, &typed) || typed.Unwrap() == nil {
					t.Fatal("expected typed error preserving driver cause")
				}
				if strings.Contains(err.Error(), "fixture-secret") || strings.Contains(err.Error(), "localhost") {
					t.Fatal("public parse error contains connection details")
				}
				if typed.Code != "" || typed.ServerMessage != "" {
					t.Fatal("local parsing failure must not invent server metadata")
				}
			}
		})
	}
}

func TestConfigErrorPreservesCauseWithoutFormattingIt(t *testing.T) {
	cause := errors.New("fixture-secret")
	err := newConfigError("parsing connection config", cause)
	if err.Error() != "parsing connection config: invalid connection configuration" {
		t.Fatal("expected neutral public error with operation context")
	}
	if !errors.Is(err, cause) || err.Unwrap() != cause {
		t.Fatal("original cause must remain discoverable")
	}
}

func TestWrapPgErrorPreservesSQLStateThroughErrorTrees(t *testing.T) {
	serverErr := &pgconn.PgError{Code: "57014", Message: "statement timeout"}
	otherErr := errors.New("connection cleanup failed")
	for name, cause := range map[string]error{
		"direct":      serverErr,
		"wrapped":     fmt.Errorf("query failed: %w", serverErr),
		"joined":      errors.Join(otherErr, serverErr),
		"nested join": fmt.Errorf("query failed: %w", errors.Join(otherErr, fmt.Errorf("server: %w", serverErr))),
	} {
		t.Run(name, func(t *testing.T) {
			got := wrapPgError("executing query", cause)
			if got.Code != serverErr.Code || got.ServerMessage != serverErr.Message {
				t.Fatalf("lost server metadata: %#v", got)
			}
			if got.Unwrap() != cause || !errors.Is(got, serverErr) {
				t.Fatal("must preserve the original error tree")
			}
			var found *pgconn.PgError
			if !errors.As(got, &found) || found != serverErr {
				t.Fatal("errors.As must find the original server error")
			}
		})
	}
}

func TestWrapPgErrorWithoutServerError(t *testing.T) {
	if got := wrapPgError("executing query", nil); got != nil {
		t.Fatalf("nil error must stay nil, got %#v", got)
	}
	cause := errors.Join(errors.New("network down"), errors.New("cleanup failed"))
	got := wrapPgError("executing query", cause)
	if got.Code != "" || got.ServerMessage != "" {
		t.Fatalf("non-server errors must not gain SQLSTATE: %#v", got)
	}
	if got.Unwrap() != cause || !strings.HasPrefix(got.Message, "executing query: ") {
		t.Fatal("must preserve cause and operation context")
	}
}

func TestErrorPreservesMessageAndCode(t *testing.T) {
	err := &Error{
		Message:       "entity not found",
		Code:          "42P01",
		ServerMessage: "entity 'foo' does not exist",
	}
	if err.Error() != "entity not found" {
		t.Errorf("want 'entity not found', got %q", err.Error())
	}
	if err.Code != "42P01" {
		t.Errorf("want code '42P01', got %q", err.Code)
	}
}

func TestErrorUnwrapPropagatesCause(t *testing.T) {
	root := errors.New("network down")
	wrapped := newError("connecting", root)
	if !errors.Is(wrapped, root) {
		t.Error("errors.Is should match root cause")
	}
}

func TestBuildConnStringFromFields(t *testing.T) {
	cs := buildConnString(ConnectionConfig{
		Host:                     "localhost",
		Port:                     5432,
		User:                     "miracle",
		Database:                 "app",
		SSLRootCert:              "/etc/my ca.pem",
		ConnectionTimeoutSeconds: 5,
	})
	checks := []string{"host=localhost", "port=5432", "user=miracle", "dbname=app", "connect_timeout=5", "sslrootcert='/etc/my ca.pem'"}
	for _, want := range checks {
		if !strings.Contains(cs, want) {
			t.Errorf("conn string %q missing %q", cs, want)
		}
	}
}

func TestBuildConnStringDoesNotInjectStartupTimeout(t *testing.T) {
	cs := buildConnString(ConnectionConfig{
		Host:                   "h",
		StatementTimeoutMillis: 30000,
	})
	if strings.Contains(cs, "statement_timeout") {
		t.Error("statement timeout must be configured after connection")
	}
}

func TestBuildConnStringPreservesURI(t *testing.T) {
	cs := buildConnString(ConnectionConfig{
		ConnectionString: "postgresql://u:p@h:5432/d?sslmode=require",
	})
	if cs != "postgresql://u:p@h:5432/d?sslmode=require" {
		t.Errorf("URI should be preserved, got %q", cs)
	}
}

func TestQuoteLibpqValuePassesThroughSimple(t *testing.T) {
	// Valeurs sans caractère spécial
	// passent tel quel (= forme la plus courante).
	for _, v := range []string{"localhost", "miracle", "app", "5432"} {
		if got := quoteLibpqValue(v); got != v {
			t.Errorf("quoteLibpqValue(%q) = %q, want %q", v, got, v)
		}
	}
}

func TestQuoteLibpqValueQuotesAndEscapesSpecials(t *testing.T) {
	// Valeurs avec espace/quote/backslash → entourées de single
	// quotes + chars internes échappés. Sinon pgx.ParseConfig
	// casserait sur "password=p ss" (= 2 tokens).
	cases := map[string]string{
		"p ss":            "'p ss'",
		"a'b":             `'a\'b'`,
		`back\slash`:      `'back\\slash'`,
		"":                "''",
		"with\ttab":       "'with\ttab'",
		"line\nfeed":      "'line\nfeed'",
		"mix 'quote\\bar": "'mix \\'quote\\\\bar'",
	}
	for in, want := range cases {
		if got := quoteLibpqValue(in); got != want {
			t.Errorf("quoteLibpqValue(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestBuildConnStringQuotesPasswordWithSpaces(t *testing.T) {
	// Sans le quoting, le password
	// "secret pw" aurait produit "password=secret pw" qui se parse
	// comme 2 tokens (= échec libpq).
	cs := buildConnString(ConnectionConfig{
		Host:     "h",
		User:     "u",
		Password: "secret pw",
	})
	if !strings.Contains(cs, "password='secret pw'") {
		t.Errorf("conn string %q should contain quoted password, got raw", cs)
	}
}

func TestBuildConnStringPreservesURIWithExplicitTimeout(t *testing.T) {
	cs := buildConnString(ConnectionConfig{
		ConnectionString:       "postgresql://u@h:5432/d",
		StatementTimeoutMillis: 15000,
	})
	if cs != "postgresql://u@h:5432/d" {
		t.Error("URI must be preserved exactly")
	}
}
