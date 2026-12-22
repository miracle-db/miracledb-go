package miracledb

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestGlobalFindUsesBoundParameterAndMapsOccurrences(t *testing.T) {
	recorder := &recordingQueryer{result: &QueryResult{Rows: []map[string]any{
		{"entity": "customers", "field": "token", "primary_key": "c-001"},
		{"entity": "payments", "field": "metadata#/token", "primary_key": "p-009"},
	}}}
	hostile := "a;b' --"

	got, err := findOccurrences(context.Background(), recorder, hostile)
	if err != nil {
		t.Fatal(err)
	}
	want := []FindOccurrence{
		{Entity: "customers", Field: "token", PrimaryKey: "c-001"},
		{Entity: "payments", Field: "metadata#/token", PrimaryKey: "p-009"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("occurrences = %#v, want %#v", got, want)
	}
	if recorder.calls != 1 || recorder.sql != "FIND VALUE $1" || !reflect.DeepEqual(recorder.args, []any{hostile}) {
		t.Fatalf("query = calls:%d sql:%q args:%#v", recorder.calls, recorder.sql, recorder.args)
	}
	if strings.Contains(recorder.sql, hostile) {
		t.Fatal("hostile value became SQL text")
	}
}

func TestGlobalFindReturnsNonNilEmptyList(t *testing.T) {
	recorder := &recordingQueryer{result: &QueryResult{Rows: nil}}

	got, err := findOccurrences(context.Background(), recorder, "missing")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("empty lookup = %#v", got)
	}
}

func TestGlobalFindPropagatesServerErrorWithoutPartialResult(t *testing.T) {
	serverErr := &Error{Message: "index is still building", Code: "55000"}
	recorder := &recordingQueryer{result: &QueryResult{Rows: []map[string]any{
		{"entity": "customers", "field": "token", "primary_key": "c-001"},
	}}, err: serverErr}

	got, err := findOccurrences(context.Background(), recorder, "needle")
	if got != nil || !errors.Is(err, serverErr) {
		t.Fatalf("result/error = %#v/%v", got, err)
	}
	if recorder.calls != 1 {
		t.Fatalf("server failure calls = %d", recorder.calls)
	}
}

func TestGlobalFindRejectsInvalidCallsBeforeIO(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	for name, run := range map[string]func(*recordingQueryer) error{
		"nil context": func(r *recordingQueryer) error {
			_, err := findOccurrences(nil, r, "needle")
			return err
		},
		"cancelled context": func(r *recordingQueryer) error {
			_, err := findOccurrences(cancelled, r, "needle")
			return err
		},
		"nil executor": func(_ *recordingQueryer) error {
			_, err := findOccurrences(context.Background(), nil, "needle")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &recordingQueryer{}
			if err := run(recorder); err == nil {
				t.Fatal("invalid call accepted")
			}
			if recorder.calls != 0 {
				t.Fatalf("invalid call performed I/O: %d", recorder.calls)
			}
		})
	}

	if got, err := (*Client)(nil).Find(context.Background(), "needle"); got != nil || !errors.Is(err, errFindExecutor) {
		t.Fatalf("nil client = %#v/%v", got, err)
	}
	if got, err := (&Pool{}).Find(context.Background(), "needle"); got != nil || !errors.Is(err, errFindExecutor) {
		t.Fatalf("zero pool = %#v/%v", got, err)
	}
}

func TestGlobalFindRejectsMalformedResponseAtomically(t *testing.T) {
	for name, result := range map[string]*QueryResult{
		"nil result": nil,
		"missing column after valid row": {Rows: []map[string]any{
			{"entity": "customers", "field": "token", "primary_key": "c-001"},
			{"entity": "payments", "field": "token"},
		}},
		"wrong type": {Rows: []map[string]any{
			{"entity": "customers", "field": "token", "primary_key": []byte("c-001")},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &recordingQueryer{result: result}
			got, err := findOccurrences(context.Background(), recorder, "needle")
			if got != nil || !errors.Is(err, errMalformedFindReply) {
				t.Fatalf("partial/malformed response = %#v/%v", got, err)
			}
		})
	}
}
