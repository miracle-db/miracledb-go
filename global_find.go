package miracledb

import "context"

var (
	errNilFindContext     = &Error{Message: "miracledb: find context must not be nil"}
	errFindExecutor       = &Error{Message: "miracledb: find executor is unavailable"}
	errMalformedFindReply = &Error{Message: "miracledb: malformed FIND VALUE response"}
)

// FindOccurrence identifies one entity field containing a globally indexed
// value. Results retain the server's stable entity, field, and primary-key
// order.
type FindOccurrence struct {
	Entity     string
	Field      string
	PrimaryKey string
}

// Find looks up value through the server's global inverted index. The value is
// always sent as a bound Extended Query parameter; it is never SQL text.
//
// FIND VALUE can return SQLSTATE 55000 while the index is building or stale,
// and 0A000 for schemas/modes the server cannot search safely. Those typed
// server errors are returned unchanged by this helper.
func (c *Client) Find(ctx context.Context, value string) ([]FindOccurrence, error) {
	if c == nil {
		return nil, errFindExecutor
	}
	return findOccurrences(ctx, c, value)
}

// Find is the concurrent-pool variant of Client.Find. Each call uses one pool
// connection for the duration of the query.
func (p *Pool) Find(ctx context.Context, value string) ([]FindOccurrence, error) {
	if p == nil || p.pool == nil {
		return nil, errFindExecutor
	}
	return findOccurrences(ctx, p, value)
}

func findOccurrences(ctx context.Context, executor builderQueryer, value string) ([]FindOccurrence, error) {
	if ctx == nil {
		return nil, errNilFindContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if executor == nil {
		return nil, errFindExecutor
	}

	result, err := executor.Query(ctx, "FIND VALUE $1", value)
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, errMalformedFindReply
	}

	occurrences := make([]FindOccurrence, len(result.Rows))
	for i, row := range result.Rows {
		entity, entityOK := row["entity"].(string)
		field, fieldOK := row["field"].(string)
		primaryKey, primaryKeyOK := row["primary_key"].(string)
		if !entityOK || !fieldOK || !primaryKeyOK {
			return nil, errMalformedFindReply
		}
		occurrences[i] = FindOccurrence{
			Entity: entity, Field: field, PrimaryKey: primaryKey,
		}
	}
	return occurrences, nil
}
