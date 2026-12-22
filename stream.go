package miracledb

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueryEach processes rows sequentially without accumulating them in the SDK.
// The callback runs while this connection is busy: do not query it recursively.
// A nil callback is rejected before SQL is sent. On success, the result contains
// metadata only (Rows is nil). An error returns no result, but callbacks already
// completed are not undone. Stopping iteration does not imply SQL rollback.
func (c *Client) QueryEach(ctx context.Context, sql string, visit func(map[string]any) error, args ...any) (result *QueryResult, err error) {
	if visit == nil {
		return nil, &Error{Message: "QueryEach requires a non-nil callback"}
	}
	if c.conn == nil && c.native == nil {
		return nil, &Error{Message: "client not connected (or already closed)"}
	}
	if c.observer != nil {
		defer c.observer.finishResult(QueryKindStream, sql, args, false, time.Now(), &result, &err)
	}
	rows, err := c.rows(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing query", err)
	}
	return visitRows(ctx, rows, visit)
}

// QueryEach holds one pool connection until iteration and cleanup finish.
// It has the same callback and result contract as Client.QueryEach. Avoid
// synchronous nested pool queries: they can deadlock when the pool is full.
func (p *Pool) QueryEach(ctx context.Context, sql string, visit func(map[string]any) error, args ...any) (result *QueryResult, err error) {
	if visit == nil {
		return nil, &Error{Message: "QueryEach requires a non-nil callback"}
	}
	if p.pool == nil && p.native == nil {
		return nil, &Error{Message: "pool not initialized"}
	}
	if p.observer != nil {
		defer p.observer.finishResult(QueryKindStream, sql, args, false, time.Now(), &result, &err)
	}
	rows, err := p.rows(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing query", err)
	}
	return visitRows(ctx, rows, visit)
}

// ExecuteEach executes this prepared statement with bound parameters and visits
// rows using the same incremental processing and cleanup contract as QueryEach.
// The owning connection remains busy until cleanup completes. A nil callback
// is rejected before execution. Callback effects and SQL writes are not rolled
// back on failure; no automatic retry is performed.
func (p *PreparedStatement) ExecuteEach(ctx context.Context, visit func(map[string]any) error, args ...any) (result *QueryResult, err error) {
	if visit == nil {
		return nil, &Error{Message: "ExecuteEach requires a non-nil callback"}
	}
	if p.conn == nil && p.native == nil {
		return nil, &Error{Message: "prepared statement not initialized"}
	}
	if p.observer != nil {
		defer p.observer.finishResult(QueryKindStream, p.sql, args, false, time.Now(), &result, &err)
	}
	rows, err := p.rows(ctx, args)
	if err != nil {
		return nil, wrapPgError("executing prepared statement", err)
	}
	return visitRows(ctx, rows, visit)
}

func visitRows(ctx context.Context, rows pgx.Rows, visit func(map[string]any) error) (*QueryResult, error) {
	defer rows.Close()
	descriptions := rows.FieldDescriptions()
	fields := make([]FieldInfo, len(descriptions))
	for i, field := range descriptions {
		fields[i] = FieldInfo{Name: field.Name, TypeOID: field.DataTypeOID}
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, wrapPgError("iterating rows", err)
		}
		if !rows.Next() {
			break
		}
		values, err := rows.Values()
		if err != nil {
			return nil, wrapPgError("reading row", err)
		}
		row := make(map[string]any, len(fields))
		for i, field := range fields {
			row[field.Name] = values[i]
		}
		// Reading/decoding may have outlived the context. Do not start user
		// work once cancellation is observable at this callback boundary.
		if err := ctx.Err(); err != nil {
			return nil, wrapPgError("iterating rows", err)
		}
		if err := visit(row); err != nil {
			return nil, wrapPgError("visiting row", err)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, wrapPgError("iterating rows", err)
	}
	tag := rows.CommandTag()
	return &QueryResult{RowCount: tag.RowsAffected(), Command: commandVerb(tag.String()), Fields: fields}, nil
}
