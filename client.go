package miracledb

// Client MiracleDB pour Go.
//
// Wrapper minimal au-dessus de github.com/jackc/pgx/v5. On profite
// de tout ce qui fonctionne déjà côté pgx/MiracleDB (SCRAM-SHA-256,
// TLS, Extended Query, paramètres bindés natifs $1, $2..., pool
// via pgxpool) sans réimplémenter le wire protocol.
//
// Surface :
//   - New(ctx, config) → *Client — connecte immédiatement.
//   - Query(ctx, sql, args...) → QueryResult — Simple Query.
//   - Prepare(ctx, sql) → *PreparedStatement — Extended Query.
//   - Close(ctx) — ferme la connexion.
//
// Un Client est une connexion : les requêtes s'y suivent. Pour un usage
// concurrent, utiliser Pool.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Client — connexion à un serveur MiracleDB.
//
// Cycle de vie : New(ctx, config) → Query/Prepare → Close(ctx).
// Une instance Client correspond à une seule connexion TCP — pour
// la concurrence, utiliser Pool.
type Client struct {
	conn *pgx.Conn
	// native replaces conn for Protocol "native".
	native *nativeConn
	// compteur monotone pour générer
	// des noms de prepared statements uniques par Client. Préférable
	// à un nom dérivé de l'adresse pointeur (= instable entre appels,
	// peut produire des collisions ou des statements dupliqués côté
	// serveur).
	stmtCounter atomic.Uint64
	// listen holds the dedicated LISTEN connection (listen.go).
	listen listenHub
	// observer receives one QueryEvent per statement (observe.go); nil
	// when none was registered.
	observer queryObserver
}

// New — connecte au serveur MiracleDB. Retourne *Client prêt à
// utiliser ou *Error si échec d'auth ou d'IO réseau.
//
// Exemple :
//
//	db, err := miracledb.New(ctx, miracledb.ConnectionConfig{
//	    Host: "localhost", Port: 5432,
//	    User: "miracle", Database: "app",
//	    StatementTimeoutMillis: 30_000,
//	})
//	if err != nil { return err }
//	defer db.Close(ctx)
//
// opts accepts WithQueryObserver.
func New(ctx context.Context, config ConnectionConfig, opts ...Option) (*Client, error) {
	options := collectOptions(opts)
	native, err := config.native()
	if err != nil {
		return nil, err
	}
	connString := buildConnString(config)
	if native {
		if config.StatementTimeoutMillis < 0 {
			return nil, newError("configuring statement timeout", errors.New("StatementTimeoutMillis must be >= 0"))
		}
		conn, err := dialNative(ctx, connString)
		if err != nil {
			return nil, wrapPgError("connecting to MiracleDB", err)
		}
		if config.StatementTimeoutMillis > 0 {
			if _, err := conn.exec(ctx, "SET statement_timeout = "+strconv.Itoa(config.StatementTimeoutMillis), nil); err != nil {
				_ = conn.close()
				return nil, wrapPgError("connecting to MiracleDB", err)
			}
		}
		client := &Client{native: conn, observer: options.observer}
		client.listen.observer = options.observer
		timeout := config.StatementTimeoutMillis
		client.listen.dial = func(ctx context.Context, deliver func(Notification)) (notifyConn, error) {
			return dialNativeNotify(ctx, connString, timeout, deliver)
		}
		return client, nil
	}
	pgxConfig, err := pgx.ParseConfig(connString)
	if err != nil {
		return nil, newConfigError("parsing connection config", err)
	}
	if err := configureStatementTimeout(pgxConfig, config.StatementTimeoutMillis); err != nil {
		return nil, newError("configuring statement timeout", err)
	}
	conn, err := pgx.ConnectConfig(ctx, pgxConfig)
	if err != nil {
		return nil, wrapPgError("connecting to MiracleDB", err)
	}
	client := &Client{conn: conn, observer: options.observer}
	client.listen.observer = options.observer
	listenConfig := pgxConfig.Copy()
	client.listen.dial = func(ctx context.Context, deliver func(Notification)) (notifyConn, error) {
		return dialPgNotify(ctx, listenConfig, deliver)
	}
	return client, nil
}

// Query — exécute une requête SQL avec paramètres positionnels
// ($1, $2...) et retourne un QueryResult avec rows (= map[string]any
// par row), row count, command tag, fields.
//
// Exemple :
//
//	res, err := db.Query(ctx,
//	    "SELECT * FROM customers WHERE country = $1 AND age > $2",
//	    "FR", 25,
//	)
func (c *Client) Query(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	if c.conn == nil && c.native == nil {
		return nil, &Error{Message: "client not connected (or already closed)"}
	}
	if c.observer != nil {
		defer c.observer.finishResult(QueryKindQuery, sql, args, false, time.Now(), &result, &err)
	}
	rows, err := c.rows(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing query", err)
	}
	defer rows.Close()
	return readRows(rows)
}

// Exec — variante de Query pour les statements sans rows
// (= INSERT/UPDATE/DELETE). Retourne le command tag + row count
// sans matérialiser de rows. Utiliser quand on n'a pas besoin du
// RETURNING (= économise un round-trip).
func (c *Client) Exec(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	if c.conn == nil && c.native == nil {
		return nil, &Error{Message: "client not connected (or already closed)"}
	}
	if c.observer != nil {
		defer c.observer.finishResult(QueryKindQuery, sql, args, false, time.Now(), &result, &err)
	}
	tag, err := c.execTag(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing statement", err)
	}
	return &QueryResult{
		Rows:     nil,
		RowCount: tag.RowsAffected(),
		Command:  commandVerb(tag.String()),
	}, nil
}

// rows runs sql on the client's connection (pgx or native).
func (c *Client) rows(ctx context.Context, sql string, args []any) (pgx.Rows, error) {
	if c.native != nil {
		return c.native.query(ctx, sql, args, nil)
	}
	return c.conn.Query(ctx, sql, args...)
}

// execTag runs a statement without rows (pgx or native).
func (c *Client) execTag(ctx context.Context, sql string, args []any) (pgconn.CommandTag, error) {
	if c.native != nil {
		result, err := c.native.exec(ctx, sql, args)
		if err != nil {
			return pgconn.CommandTag{}, err
		}
		return result.commandTag(), nil
	}
	return c.conn.Exec(ctx, sql, args...)
}

// commandVerb extrait le verbe d'un command tag pgwire (= "INSERT 0 5"
// → "INSERT"). Partagé entre Client.Exec, Pool.Exec et readRows.
func commandVerb(tag string) string {
	return strings.SplitN(tag, " ", 2)[0]
}

// Prepare — prépare un statement (= Extended Query Protocol côté
// wire). Le serveur cache le plan parsé/optimisé, les exécutions
// suivantes sont plus rapides. Utile pour les statements exécutés
// en boucle.
//
// Exemple :
//
//	insert, err := db.Prepare(ctx,
//	    "INSERT INTO customers (id, country, age) VALUES ($1, $2, $3)",
//	)
//	if err != nil { return err }
//	for _, c := range customers {
//	    _, _ = insert.Execute(ctx, c.ID, c.Country, c.Age)
//	}
func (c *Client) Prepare(ctx context.Context, sql string) (*PreparedStatement, error) {
	if c.native != nil {
		// The native protocol plans every statement: nothing to prepare
		// server-side; the statement keeps its SQL.
		return &PreparedStatement{native: c.native, sql: sql, observer: c.observer}, nil
	}
	if c.conn == nil {
		return nil, &Error{Message: "client not connected (or already closed)"}
	}
	name := fmt.Sprintf("mdb_stmt_%d", c.stmtCounter.Add(1))
	_, err := c.conn.Prepare(ctx, name, sql)
	if err != nil {
		return nil, wrapPgError("preparing statement", err)
	}
	return &PreparedStatement{conn: c.conn, name: name, sql: sql, observer: c.observer}, nil
}

// Close — ferme la connexion proprement (= envoie le Terminate
// côté wire). Idempotent — Close répété est no-op.
func (c *Client) Close(ctx context.Context) error {
	c.listen.closeAll()
	if c.native != nil {
		native := c.native
		c.native = nil
		if err := native.close(); err != nil {
			return wrapPgError("closing connection", err)
		}
		return nil
	}
	if c.conn == nil {
		return nil
	}
	conn := c.conn
	c.conn = nil
	if err := conn.Close(ctx); err != nil {
		return wrapPgError("closing connection", err)
	}
	return nil
}

// PreparedStatement — statement préparé exécutable plusieurs fois
// avec différents paramètres. Le nom interne est dérivé de l'adresse
// pointeur du SQL string pour garantir l'unicité côté serveur.
type PreparedStatement struct {
	conn *pgx.Conn
	name string
	// native replaces conn and name for Protocol "native", which runs
	// sql directly; sql is also the text reported to the observer.
	native   *nativeConn
	sql      string
	observer queryObserver
}

// rows runs the statement on its connection.
func (p *PreparedStatement) rows(ctx context.Context, args []any) (pgx.Rows, error) {
	if p.native != nil {
		return p.native.query(ctx, p.sql, args, nil)
	}
	return p.conn.Query(ctx, p.name, args...)
}

// Execute — exécute le statement préparé avec les paramètres
// positionnels.
func (p *PreparedStatement) Execute(ctx context.Context, args ...any) (result *QueryResult, err error) {
	if p.observer != nil {
		defer p.observer.finishResult(QueryKindExecute, p.sql, args, false, time.Now(), &result, &err)
	}
	rows, err := p.rows(ctx, args)
	if err != nil {
		return nil, wrapPgError("executing prepared statement", err)
	}
	defer rows.Close()
	return readRows(rows)
}

// ---------------------------------------------------------------------------
// Helpers privés
// ---------------------------------------------------------------------------

// buildConnString construit la chaîne de connexion à partir de la
// config. Format key=value (= libpq) pour éviter le parsing URI
// quand on construit depuis des champs. Si ConnectionString est
// fourni, on l'utilise tel quel. Le timeout explicite est appliqué après
// connexion, sans réécrire la DSN ni ses options.
func buildConnString(config ConnectionConfig) string {
	if config.ConnectionString != "" {
		return config.ConnectionString
	}

	var parts []string
	if config.Host != "" {
		parts = append(parts, "host="+quoteLibpqValue(config.Host))
	}
	if config.Port != 0 {
		parts = append(parts, fmt.Sprintf("port=%d", config.Port))
	}
	if config.User != "" {
		parts = append(parts, "user="+quoteLibpqValue(config.User))
	}
	if config.Password != "" {
		parts = append(parts, "password="+quoteLibpqValue(config.Password))
	}
	if config.Database != "" {
		parts = append(parts, "dbname="+quoteLibpqValue(config.Database))
	}
	if config.SSLMode != "" {
		parts = append(parts, "sslmode="+quoteLibpqValue(config.SSLMode))
	}
	if config.SSLRootCert != "" {
		parts = append(parts, "sslrootcert="+quoteLibpqValue(config.SSLRootCert))
	}
	timeout := config.ConnectionTimeoutSeconds
	if timeout == 0 {
		timeout = 10
	}
	parts = append(parts, fmt.Sprintf("connect_timeout=%d", timeout))
	return strings.Join(parts, " ")
}

// configureStatementTimeout runs before pgx exposes a physical connection.
// pgconn closes the socket if AfterConnect fails. Sharing the hook with
// pgxpool covers initial, additional and replacement connections alike.
func configureStatementTimeout(config *pgx.ConnConfig, millis int) error {
	if millis < 0 {
		return errors.New("StatementTimeoutMillis must be >= 0")
	}
	if millis == 0 {
		return nil // Preserve server/DSN policy unless explicitly overridden.
	}
	previous := config.AfterConnect
	config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if previous != nil {
			if err := previous(ctx, conn); err != nil {
				return err
			}
		}
		// Only an integer is rendered; DSN contents never become SQL.
		_, err := conn.Exec(ctx, "SET statement_timeout = "+strconv.Itoa(millis)).ReadAll()
		return err
	}
	return nil
}

// quoteLibpqValue échappe une valeur pour le format key=value de
// libpq. sans ça, un user/password qui
// contient espace, quote ou backslash casse le parsing pgx (ex:
// password "p ss" produit "password=p ss" qui parse comme deux
// tokens). Règle libpq : si la valeur contient espace/quote/backslash
// (ou est vide), entourer de single quotes et échapper backslash +
// single quote internes.
func quoteLibpqValue(v string) string {
	if v == "" {
		return "''"
	}
	if !strings.ContainsAny(v, " '\\\t\n\r") {
		return v
	}
	var b strings.Builder
	b.Grow(len(v) + 4)
	b.WriteByte('\'')
	for i := 0; i < len(v); i++ {
		c := v[i]
		if c == '\'' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	b.WriteByte('\'')
	return b.String()
}

// readRows matérialise les rows pgx en QueryResult MiracleDB. Lit
// toutes les rows. Utiliser QueryEach pour un traitement progressif.
func readRows(rows pgx.Rows) (*QueryResult, error) {
	fields := make([]FieldInfo, len(rows.FieldDescriptions()))
	for i, f := range rows.FieldDescriptions() {
		fields[i] = FieldInfo{Name: string(f.Name), TypeOID: f.DataTypeOID}
	}
	var out []map[string]any
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, wrapPgError("reading row", err)
		}
		row := make(map[string]any, len(fields))
		for i, f := range fields {
			row[f.Name] = values[i]
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapPgError("iterating rows", err)
	}
	tag := rows.CommandTag()
	return &QueryResult{
		Rows:     out,
		RowCount: tag.RowsAffected(),
		Command:  commandVerb(tag.String()),
		Fields:   fields,
	}, nil
}

// wrapPgError convertit une erreur pgx en *Error MiracleDB typée.
// Préserve le SQLSTATE si l'erreur est une *pgconn.PgError.
func wrapPgError(context string, err error) *Error {
	if err == nil {
		return nil
	}
	out := &Error{
		Message: fmt.Sprintf("%s: %v", context, err),
		cause:   err,
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		out.Code = pgErr.Code
		out.ServerMessage = pgErr.Message
		out.Detail = pgErr.Detail
		out.Hint = pgErr.Hint
		out.Severity = pgErr.Severity
		out.Constraint = pgErr.ConstraintName
		out.Table = pgErr.TableName
		out.Column = pgErr.ColumnName
		var native *nativeServerError
		if errors.As(err, &native) && native.hasRetryable {
			out.Retryable = native.retryable
		} else {
			out.Retryable = retryableSQLState(pgErr.Code, pgErr.Message)
		}
		return out
	}
	var inner *Error
	if errors.As(err, &inner) {
		// An SDK error wrapped again (a callback returning one, for
		// example) keeps its fields.
		out.Code = inner.Code
		out.ServerMessage = inner.ServerMessage
		out.Detail = inner.Detail
		out.Hint = inner.Hint
		out.Severity = inner.Severity
		out.Retryable = inner.Retryable
		out.Constraint = inner.Constraint
		out.Table = inner.Table
		out.Column = inner.Column
	}
	return out
}

// retryableSQLState is the PostgreSQL-protocol rule for Error.Retryable:
// serialization failure, deadlock, lock not available, admission
// saturation, and a cancellation raised by a statement timeout (not one
// requested by the user).
func retryableSQLState(code, message string) bool {
	switch code {
	case "40001", "40P01", "55P03", "53300", "53400":
		return true
	case "57014":
		return strings.Contains(message, "statement timeout")
	}
	return false
}
