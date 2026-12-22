package miracledb

// REVERT builder (docs/guide/sdk-builder-schema-parity.md, section 6):
//
//	result, err := db.Revert("wallets").Actor("admin").Between(from, to).Execute(ctx)
//
// REVERT is not parameterised: the timestamps and the actor are literals.
// The entity is validated as [a-z_][a-z0-9_]* and sent bare, the actor is a
// single-quoted literal with ' doubled. The command runs on its own: it is not
// exposed on *Transaction (the server refuses REVERT inside BEGIN … COMMIT).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

var (
	errRevertWindowMissing  = &Error{Message: "miracledb: REVERT requires Between(from, to)"}
	errRevertWindowReversed = &Error{Message: "miracledb: REVERT window start must not be after its end"}
	errInvalidRevertActor   = &Error{Message: "miracledb: REVERT actor must be non-empty and contain no NUL character"}
)

type revertExecer interface {
	Query(context.Context, string, ...any) (*QueryResult, error)
	Exec(context.Context, string, ...any) (*QueryResult, error)
}

// RevertResult is the outcome of RevertBuilder.Execute.
type RevertResult struct {
	// Applied is the number of rows affected, as reported by the server.
	Applied int64
}

// Actions reported by RevertBuilder.Preview.
const (
	// RevertActionDelete: the row was inserted in the window, REVERT deletes it.
	RevertActionDelete = "delete"
	// RevertActionRestore: the row was deleted in the window, REVERT recreates it.
	RevertActionRestore = "restore"
	// RevertActionUpdate: REVERT puts the row back to its baseline values.
	RevertActionUpdate = "update"
)

// RevertPreviewRow is one row REVERT would write.
type RevertPreviewRow struct {
	// PrimaryKey is the primary key as text ("(a,b)" for a composite key).
	PrimaryKey string
	// Action is RevertActionDelete, RevertActionRestore or RevertActionUpdate.
	Action string
	// Current is the row as it is now, nil when absent. Numbers are
	// json.Number so int64 values keep their exact value.
	Current map[string]any
	// Restored is the row after the REVERT, nil when REVERT deletes it.
	Restored map[string]any
}

// RevertPreview is the outcome of RevertBuilder.Preview.
type RevertPreview struct {
	// Rows are ordered by primary key, as the server returns them.
	Rows []RevertPreviewRow
	// Count is the number of rows REVERT would write: the Applied count
	// Execute would report on the same data.
	Count int64
}

// RevertBuilder builds one REVERT FROM command. Every method returns an
// independent value; validation errors surface at ToSQL or Execute, before
// any SQL is sent.
type RevertBuilder struct {
	executor revertExecer
	entity   string
	actor    *string
	from     string
	to       string
	err      error
}

// Revert starts a REVERT FROM entity command on this client's connection.
func (c *Client) Revert(entity string) RevertBuilder { return newRevertBuilder(c, entity) }

// Revert starts a REVERT FROM entity command run on a pooled connection.
func (p *Pool) Revert(entity string) RevertBuilder { return newRevertBuilder(p, entity) }

func newRevertBuilder(executor revertExecer, entity string) RevertBuilder {
	r := RevertBuilder{executor: executor, entity: entity}
	if !validBuilderIdentifier(entity) {
		r.err = errInvalidBuilderIdentifier
	}
	return r
}

// Actor limits the REVERT to the writes made by actor. An empty actor or one
// containing a NUL character is refused.
func (r RevertBuilder) Actor(actor string) RevertBuilder {
	if actor == "" || strings.ContainsRune(actor, 0) {
		if r.err == nil {
			r.err = errInvalidRevertActor
		}
		return r
	}
	r.actor = &actor
	return r
}

// Between sets the inclusive window [from, to], converted to UTC. A window
// whose start follows its end is refused.
func (r RevertBuilder) Between(from, to time.Time) RevertBuilder {
	if r.err != nil {
		return r
	}
	fromText, err := builderTimestamp(from)
	if err != nil {
		r.err = err
		return r
	}
	toText, err := builderTimestamp(to)
	if err != nil {
		r.err = err
		return r
	}
	if from.UTC().After(to.UTC()) {
		r.err = errRevertWindowReversed
		return r
	}
	r.from, r.to = fromText, toText
	return r
}

// PreviewSQL returns the exact command Preview sends: ToSQL plus " PREVIEW".
func (r RevertBuilder) PreviewSQL() (string, error) {
	sql, err := r.ToSQL()
	if err != nil {
		return "", err
	}
	return sql + " PREVIEW", nil
}

// ToSQL returns the exact command Execute sends.
func (r RevertBuilder) ToSQL() (string, error) {
	if r.err != nil {
		return "", r.err
	}
	if r.from == "" {
		return "", errRevertWindowMissing
	}
	sql := "REVERT FROM " + r.entity
	if r.actor != nil {
		sql += " WHERE actor = '" + strings.ReplaceAll(*r.actor, "'", "''") + "'"
	}
	return sql + " BETWEEN '" + r.from + "' AND '" + r.to + "'", nil
}

// Execute sends the command and returns the affected row count. Server
// refusals (window purged by retention, tenant-scoped entity for a
// non-admin user, row locks held…) return *Error with their SQLSTATE.
func (r RevertBuilder) Execute(ctx context.Context) (RevertResult, error) {
	if ctx == nil {
		return RevertResult{}, errNilBuilderContext
	}
	sql, err := r.ToSQL()
	if err != nil {
		return RevertResult{}, err
	}
	if r.executor == nil {
		return RevertResult{}, errBuilderExecutor
	}
	result, err := r.executor.Exec(ctx, sql)
	if err != nil {
		return RevertResult{}, err
	}
	return RevertResult{Applied: result.RowCount}, nil
}

// Preview sends the command with PREVIEW: the server lists the rows REVERT
// would write without changing data or history. It applies the same
// validation as Execute before any SQL, and the server applies the same
// refusals (inside a transaction, row locks held, purged history: 0A000;
// conflicts: 40001; missing Read or Revert permission: 42501). The preview is
// indicative: it does not reserve the state until Execute.
func (r RevertBuilder) Preview(ctx context.Context) (RevertPreview, error) {
	if ctx == nil {
		return RevertPreview{}, errNilBuilderContext
	}
	sql, err := r.PreviewSQL()
	if err != nil {
		return RevertPreview{}, err
	}
	if r.executor == nil {
		return RevertPreview{}, errBuilderExecutor
	}
	result, err := r.executor.Query(ctx, sql)
	if err != nil {
		return RevertPreview{}, err
	}
	return decodeRevertPreview(result)
}

func decodeRevertPreview(result *QueryResult) (RevertPreview, error) {
	preview := RevertPreview{Rows: make([]RevertPreviewRow, 0, len(result.Rows))}
	for i, row := range result.Rows {
		key, ok := row["primary_key"].(string)
		if !ok {
			return RevertPreview{}, revertPreviewError(i, "primary_key", row["primary_key"])
		}
		action, _ := row["action"].(string)
		switch action {
		case RevertActionDelete, RevertActionRestore, RevertActionUpdate:
		default:
			return RevertPreview{}, revertPreviewError(i, "action", row["action"])
		}
		current, err := decodeRevertValues(i, "current_values", row["current_values"])
		if err != nil {
			return RevertPreview{}, err
		}
		restored, err := decodeRevertValues(i, "restored_values", row["restored_values"])
		if err != nil {
			return RevertPreview{}, err
		}
		preview.Rows = append(preview.Rows, RevertPreviewRow{PrimaryKey: key, Action: action, Current: current, Restored: restored})
	}
	preview.Count = int64(len(preview.Rows))
	return preview, nil
}

func decodeRevertValues(index int, column string, value any) (map[string]any, error) {
	var raw []byte
	switch v := value.(type) {
	case nil:
		return nil, nil
	case string:
		raw = []byte(v)
	case []byte:
		raw = v
	default:
		return nil, revertPreviewError(index, column, value)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var values map[string]any
	if err := decoder.Decode(&values); err != nil || decoder.More() {
		return nil, revertPreviewError(index, column, value)
	}
	return values, nil
}

func revertPreviewError(index int, column string, value any) error {
	text := []rune(fmt.Sprint(value))
	if len(text) > 64 {
		text = append(text[:64], '…')
	}
	return &Error{Message: fmt.Sprintf("miracledb: REVERT PREVIEW row %d: unexpected %s %q", index, column, string(text))}
}
