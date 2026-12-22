package miracledb

import "context"

// Ping checks the existing connection using SHOW statement_timeout.
// Use a context with a deadline. Like other Client operations, Ping must not
// run concurrently on the same Client. Success is not a durability, schema,
// or future availability guarantee. The client does not reconnect on failure.
func (c *Client) Ping(ctx context.Context) error {
	if c.conn == nil && c.native == nil {
		return &Error{Message: "client not connected (or already closed)"}
	}
	if err := ctx.Err(); err != nil {
		return wrapPgError("pinging MiracleDB", err)
	}
	// pgx's native Ping sends a comment-only query, which MiracleDB rejects.
	if _, err := c.execTag(ctx, "SHOW statement_timeout", nil); err != nil {
		return wrapPgError("pinging MiracleDB", err)
	}
	return nil
}

// Ping acquires one connection, executes SHOW statement_timeout, then releases
// it. A lazy pool may open a connection. Use a deadline:
// acquisition can wait behind application queries. Success checks only this
// connection, not every pool connection or application readiness.
func (p *Pool) Ping(ctx context.Context) error {
	if p.pool == nil && p.native == nil {
		return &Error{Message: "pool not initialized"}
	}
	if err := ctx.Err(); err != nil {
		return wrapPgError("pinging MiracleDB pool", err)
	}
	if _, err := p.execTag(ctx, "SHOW statement_timeout", nil); err != nil {
		return wrapPgError("pinging MiracleDB pool", err)
	}
	return nil
}
