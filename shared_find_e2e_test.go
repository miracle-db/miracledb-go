package miracledb

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func requiredSharedFindEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required for shared FIND E2E", name)
	}
	return value
}

func findWithIndexRetry(ctx context.Context, db *Client, target string) ([]FindOccurrence, error) {
	deadline := time.Now().Add(8 * time.Second)
	var lastNotReady error
	for time.Now().Before(deadline) {
		occurrences, err := db.Find(ctx, target)
		if err == nil {
			if len(occurrences) > 0 {
				return occurrences, nil
			}
		} else {
			var sdkErr *Error
			if !errors.As(err, &sdkErr) || sdkErr.Code != "55000" {
				return nil, err
			}
			lastNotReady = err
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		if remaining > 100*time.Millisecond {
			remaining = 100 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(remaining):
		}
	}
	if lastNotReady != nil {
		return nil, lastNotReady
	}
	return nil, &Error{Message: "FIND VALUE index returned no occurrence for " + target}
}

func TestE2EGlobalFindReturnsExactSharedOccurrence(t *testing.T) {
	configured := os.Getenv("MDB_REQUIRE_E2E") == "1" ||
		hasTestConfig("MDB_TEST_") || os.Getenv("MDB_FIND_SHARED_TARGET") != ""
	if !configured {
		t.Skip("shared FIND E2E requires an explicit fixture")
	}

	host := requiredSharedFindEnv(t, "MDB_TEST_HOST")
	portText := requiredSharedFindEnv(t, "MDB_TEST_PORT")
	user := requiredSharedFindEnv(t, "MDB_TEST_USER")
	database := requiredSharedFindEnv(t, "MDB_TEST_DB")
	target := requiredSharedFindEnv(t, "MDB_FIND_SHARED_TARGET")
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		t.Fatalf("MDB_TEST_PORT must be an integer from 1 to 65535")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := New(ctx, ConnectionConfig{
		Host:                     host,
		Port:                     uint16(port),
		User:                     user,
		Password:                 os.Getenv("MDB_TEST_PASSWORD"),
		Database:                 database,
		ConnectionTimeoutSeconds: 2,
	})
	if err != nil {
		t.Fatalf("connect external E2E server: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer closeCancel()
		_ = db.Close(closeCtx)
	})

	occurrences, err := findWithIndexRetry(ctx, db, target)
	if err != nil {
		t.Fatalf("global Find failed: %v", err)
	}
	want := []FindOccurrence{{Entity: "customers", Field: "id", PrimaryKey: target}}
	if !reflect.DeepEqual(occurrences, want) {
		t.Fatalf("occurrences = %#v, want %#v", occurrences, want)
	}
}
