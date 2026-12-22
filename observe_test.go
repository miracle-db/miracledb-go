package miracledb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestQueryObserverEmitRecoversPanic(t *testing.T) {
	var got QueryEvent
	observer := queryObserver(func(e QueryEvent) {
		got = e
		panic("boom")
	})
	observer.emit(QueryKindExecute, "SELECT $1", []any{1}, true, time.Now(), 3, nil)
	if got.SQL != "SELECT $1" || got.ParamCount != 1 || got.RowCount != 3 || !got.InTransaction || got.DurationMs < 0 {
		t.Fatalf("event %+v", got)
	}
}

func TestQueryObserverRedactsClientErrors(t *testing.T) {
	secret := "hunter2-secret"
	client := errors.New(`failed to encode args[0]: unable to encode "` + secret + `"`)
	redacted := redactEventError(client, []any{secret})
	if redacted == nil || strings.Contains(redacted.Error(), secret) || errors.Unwrap(redacted) != nil {
		t.Fatalf("not redacted: %v", redacted)
	}
	server := &Error{Message: "duplicate " + secret, Code: "23505"}
	if redactEventError(server, []any{secret}) != error(server) {
		t.Fatal("server error must pass through")
	}
	if redactEventError(client, nil) != client {
		t.Fatal("no params: error unchanged")
	}
}

func TestQueryObserverRedactsNonStringValues(t *testing.T) {
	var amount int64 = 987654321
	encode := errors.New("failed to encode args[1]: unable to encode 987654321 into text format")
	redacted := redactEventError(encode, []any{"id", amount})
	if strings.Contains(redacted.Error(), "987654321") {
		t.Fatalf("int64 value not redacted: %v", redacted)
	}
	short := errors.New("failed to encode args[0]: 42")
	if redactEventError(short, []any{42}) != short {
		t.Fatal("values shorter than 3 characters are not looked for")
	}
	if strings.Contains(redactEventError(errors.New("bad 3.25 value"), []any{3.25}).Error(), "3.25") {
		t.Fatal("float value not redacted")
	}
}

func TestWithQueryObserverNil(t *testing.T) {
	if collectOptions([]Option{WithQueryObserver(nil), nil}).observer != nil {
		t.Fatal("nil observer registered")
	}
}

func TestQueryObserverSavepointEventCarriesTheReturnedError(t *testing.T) {
	driver := &fakeTransactionDriver{execErrFor: func(sql string) error {
		if strings.HasPrefix(sql, "SAVEPOINT") {
			return errors.New("savepoint refused")
		}
		return nil
	}}
	pool := transactionTestPool(&fakeTransactionLease{tx: driver}, nil)
	var events []QueryEvent
	pool.observer = func(e QueryEvent) { events = append(events, e) }
	var returned error
	_ = pool.WithTransaction(context.Background(), func(tx *Transaction) error {
		returned = tx.Savepoint(context.Background(), func(*Transaction) error { return nil })
		return returned
	})
	var savepoint *QueryEvent
	for i := range events {
		if events[i].SQL == "SAVEPOINT sp_1" {
			savepoint = &events[i]
		}
	}
	if returned == nil || savepoint == nil || savepoint.Err != returned {
		t.Fatalf("savepoint event %+v, returned %v", savepoint, returned)
	}
	if !strings.Contains(returned.Error(), "creating savepoint") {
		t.Fatalf("returned %v", returned)
	}
}
