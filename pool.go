package miracledb

// Pool de connexions natif. Wrappe
// `github.com/jackc/pgx/v5/pgxpool` (= part de pgx/v5, pas de
// nouvelle dépendance) et expose la même surface que `Client`
// (Query/Exec/Schema*/helpers Temporal via SQL) mais sur un pool
// concurrent — chaque appel acquiert/relâche une connexion du pool
// automatiquement.
//
// Quand utiliser `Pool` vs `Client` :
//   - `Client` = 1 connexion, séquentiel (= scripts, CLI, LISTEN).
//   - `Pool` = serveur applicatif multi-requêtes concurrentes.

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const transactionCleanupTimeout = 5 * time.Second

type transactionDriver interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Commit(context.Context) error
	Rollback(context.Context) error
}

type transactionLease interface {
	// Begin sends beginSQL, built by the SDK from TransactionOptions.
	Begin(ctx context.Context, beginSQL string) (transactionDriver, error)
	Release()
	Discard(context.Context)
}

type pgxPoolLease struct{ conn *pgxpool.Conn }

func (l *pgxPoolLease) Begin(ctx context.Context, beginSQL string) (transactionDriver, error) {
	return l.conn.BeginTx(ctx, pgx.TxOptions{BeginQuery: beginSQL})
}
func (l *pgxPoolLease) Release() { l.conn.Release() }
func (l *pgxPoolLease) Discard(ctx context.Context) {
	conn := l.conn.Hijack()
	_ = conn.Close(ctx)
}

// Pool — pool de connexions MiracleDB. Sûr pour un usage concurrent
// depuis plusieurs goroutines. Cycle de vie : NewPool → Query/Exec →
// Close.
type Pool struct {
	pool *pgxpool.Pool
	// native replaces pool for Protocol "native".
	native *nativePool
	// acquireTransaction is a unit-test seam. Production pools leave it nil.
	acquireTransaction func(context.Context) (transactionLease, error)
	// listen holds the dedicated LISTEN connection (listen.go).
	listen listenHub
	// observer receives one QueryEvent per statement (observe.go).
	observer queryObserver
}

// Transaction is a callback-scoped transaction handle. Query and Exec are
// serialized with finalization; calls after the callback returns fail.
type Transaction struct {
	mu      sync.Mutex
	closing atomic.Bool
	driver  transactionDriver
	active  bool
	failure error
	// failures counts failed statements; lastFailure is the latest one.
	// Savepoint uses them to tell what failed inside it.
	failures    int
	lastFailure error
	// savepoints counts the savepoints opened by Savepoint (sp_1, sp_2…).
	savepoints int
	// unusable is set when a ROLLBACK TO SAVEPOINT failed: the transaction
	// can only end in ROLLBACK.
	unusable error
	// observer is the pool's (observe.go); nil when none was registered.
	observer queryObserver
}

// execControl sends a transaction-control statement (SAVEPOINT…) on the
// driver and returns its error wrapped with context (nil on success); the
// observer receives that same error.
func (tx *Transaction) execControl(ctx context.Context, sql, context string) error {
	var start time.Time
	if tx.observer != nil {
		start = time.Now()
	}
	var wrapped error
	if _, err := tx.driver.Exec(ctx, sql); err != nil {
		wrapped = wrapPgError(context, err)
	}
	if tx.observer != nil {
		tx.observer.emit(QueryKindTransaction, sql, nil, true, start, -1, wrapped)
	}
	return wrapped
}

// Query executes and materializes rows on the transaction's pinned connection.
func (tx *Transaction) Query(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.usable(); err != nil {
		return nil, err
	}
	if reason := transactionSQLRefusal(sql); reason != "" {
		return nil, &Error{Message: reason}
	}
	if tx.observer != nil {
		defer tx.observer.finishResult(QueryKindQuery, sql, args, true, time.Now(), &result, &err)
	}
	rows, err := tx.driver.Query(ctx, sql, args...)
	if err != nil {
		return nil, tx.remember(wrapPgError("executing transaction query", err))
	}
	defer rows.Close()
	result, err = readRows(rows)
	if err != nil {
		return nil, tx.remember(err)
	}
	return result, nil
}

// Exec executes a statement on the transaction's pinned connection.
func (tx *Transaction) Exec(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.usable(); err != nil {
		return nil, err
	}
	if reason := transactionSQLRefusal(sql); reason != "" {
		return nil, &Error{Message: reason}
	}
	if tx.observer != nil {
		defer tx.observer.finishResult(QueryKindQuery, sql, args, true, time.Now(), &result, &err)
	}
	tag, err := tx.driver.Exec(ctx, sql, args...)
	if err != nil {
		return nil, tx.remember(wrapPgError("executing transaction statement", err))
	}
	return &QueryResult{RowCount: tag.RowsAffected(), Command: commandVerb(tag.String())}, nil
}

// usable reports why the handle may not run statements, or nil. Callers
// hold tx.mu.
func (tx *Transaction) usable() error {
	if tx.closing.Load() || !tx.active {
		return &Error{Message: "transaction handle expired"}
	}
	if tx.unusable != nil {
		return &Error{Message: "transaction unusable after a failed savepoint rollback; it will roll back", cause: tx.unusable}
	}
	return nil
}

func (tx *Transaction) remember(err error) error {
	tx.failures++
	tx.lastFailure = err
	if tx.failure == nil {
		tx.failure = err
	}
	return err
}

func (p *Pool) acquireTransactionLease(ctx context.Context) (transactionLease, error) {
	if p.acquireTransaction != nil {
		return p.acquireTransaction(ctx)
	}
	if p.native != nil {
		conn, err := p.native.acquire(ctx)
		if err != nil {
			return nil, err
		}
		return &nativePoolLease{pool: p.native, conn: conn}, nil
	}
	if p.pool == nil {
		return nil, errors.New("pool not connected (or already closed)")
	}
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &pgxPoolLease{conn: conn}, nil
}

// WithTransaction runs fn in a transaction pinned to one pool connection,
// with the server's default isolation and no retry. It is
// WithTransactionOptions with zero TransactionOptions.
func (p *Pool) WithTransaction(ctx context.Context, fn func(*Transaction) error) error {
	return p.WithTransactionOptions(ctx, TransactionOptions{}, fn)
}

// WithTransactionOptions runs fn in a transaction pinned to one pool
// connection, begun with options.Isolation and options.ReadOnly. When fn
// returns nil and none of its statements failed, the transaction commits;
// otherwise it rolls back and the error is returned.
//
// With options.Retries = N > 0, an attempt that fails with SQLSTATE 40001 or
// 40P01 (a statement or the COMMIT) is rolled back and fn runs again in a new
// transaction, up to N extra times, after a jittered backoff that ctx
// cancellation interrupts. Other errors, errors of fn that are not database
// errors, panics and a COMMIT whose outcome is unknown (broken connection)
// are never retried. fn must therefore have no side effects outside the
// database. Transaction-control and session SQL issued by fn are refused.
func (p *Pool) WithTransactionOptions(ctx context.Context, options TransactionOptions, fn func(*Transaction) error) error {
	if ctx == nil {
		return &Error{Message: "transaction context must not be nil"}
	}
	if fn == nil {
		return &Error{Message: "transaction callback must not be nil"}
	}
	beginSQL, optionsErr := options.beginSQL()
	if optionsErr != nil {
		return optionsErr
	}
	for attempt := 0; ; attempt++ {
		retryable, attemptErr := p.runTransactionAttempt(ctx, beginSQL, fn)
		if attemptErr == nil || !retryable || attempt >= options.Retries {
			return attemptErr
		}
		if waitErr := waitTransactionRetry(ctx, retryBackoff(attempt, rand.Int63n)); waitErr != nil {
			return &Error{
				Message: fmt.Sprintf("waiting to retry transaction: %v (last attempt: %v)", waitErr, attemptErr),
				cause:   errors.Join(waitErr, attemptErr),
			}
		}
	}
}

// runTransactionAttempt runs one attempt. retryable reports a failure that
// left nothing written (SQLSTATE 40001/40P01 from the server), never an
// unknown COMMIT outcome.
func (p *Pool) runTransactionAttempt(ctx context.Context, beginSQL string, fn func(*Transaction) error) (retryable bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, wrapPgError("starting transaction", err)
	}
	lease, err := p.acquireTransactionLease(ctx)
	if err != nil {
		return false, wrapPgError("acquiring transaction connection", err)
	}
	observer := p.observer
	var begun time.Time
	if observer != nil {
		begun = time.Now()
	}
	driver, err := lease.Begin(ctx, beginSQL)
	if err != nil {
		discardTransactionLease(lease)
		wrapped := wrapPgError("beginning transaction", err)
		if observer != nil {
			observer.emit(QueryKindTransaction, beginSQL, nil, true, begun, -1, wrapped)
		}
		return isRetryableTransactionError(wrapped), wrapped
	}
	if observer != nil {
		observer.emit(QueryKindTransaction, beginSQL, nil, true, begun, -1, nil)
	}
	tx := &Transaction{driver: driver, active: true, observer: observer}
	callbackReturned := false

	defer func() {
		panicValue := recover()
		tx.closing.Store(true)
		tx.mu.Lock()
		tx.active = false
		callbackFailure := err
		if callbackFailure == nil {
			callbackFailure = tx.failure
		}
		if callbackFailure == nil {
			callbackFailure = tx.unusable
		}
		if callbackFailure == nil {
			callbackFailure = ctx.Err()
		}

		// Goexit runs deferred functions without returning a panic value.
		// Only a normally returned callback may authorize COMMIT.
		if !callbackReturned || panicValue != nil || callbackFailure != nil {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), transactionCleanupTimeout)
			var rolling time.Time
			if observer != nil {
				rolling = time.Now()
			}
			rollbackErr := driver.Rollback(cleanupCtx)
			cancel()
			var rolled time.Time
			if observer != nil {
				rolled = time.Now()
			}
			if rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
				discardTransactionLease(lease)
			} else {
				lease.Release()
			}
			tx.mu.Unlock()
			// Reported once the connection is back in the pool: an observer
			// using this pool never waits for it.
			if observer != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
				var reported error
				if rollbackErr != nil {
					reported = wrapPgError("rolling back transaction", rollbackErr)
				}
				observer.emitFinished(QueryKindTransaction, "ROLLBACK", nil, true, rolling, rolled, -1, reported)
			}
			if panicValue != nil {
				panic(panicValue)
			}
			err = callbackFailure
			retryable = callbackReturned && isRetryableTransactionError(callbackFailure)
			return
		}

		var committing time.Time
		if observer != nil {
			committing = time.Now()
		}
		commitErr := driver.Commit(ctx)
		var committed time.Time
		if observer != nil {
			committed = time.Now()
		}
		if commitErr == nil || errors.Is(commitErr, pgx.ErrTxCommitRollback) {
			lease.Release()
		} else {
			discardTransactionLease(lease)
		}
		tx.mu.Unlock()
		var commitFailure *Error
		if commitErr != nil {
			commitFailure = wrapPgError("committing transaction", commitErr)
		}
		// Reported once the connection is back in the pool.
		if observer != nil && !errors.Is(commitErr, pgx.ErrTxClosed) {
			var reported error
			if commitFailure != nil {
				reported = commitFailure
			}
			observer.emitFinished(QueryKindTransaction, "COMMIT", nil, true, committing, committed, -1, reported)
		}
		if commitErr != nil {
			err = commitFailure
			// Only a server answer proves the COMMIT failed; a broken
			// connection leaves the outcome unknown.
			var pgErr *pgconn.PgError
			retryable = errors.As(commitErr, &pgErr) && isRetryableTransactionError(err)
		}
	}()

	err = fn(tx)
	callbackReturned = true
	return false, err
}

func discardTransactionLease(lease transactionLease) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), transactionCleanupTimeout)
	defer cancel()
	lease.Discard(cleanupCtx)
}

// PoolStats is a detached snapshot. Counts and durations are local to this
// pool instance, not database-wide metrics or query execution latency.
type PoolStats struct {
	MaxConns             int32
	TotalConns           int32 // ConstructingConns + AcquiredConns + IdleConns.
	AcquiredConns        int32
	IdleConns            int32
	ConstructingConns    int32
	AcquireCount         int64         // Cumulative successful acquisitions.
	AcquireDuration      time.Duration // Total time of successful acquisitions only.
	EmptyAcquireCount    int64         // Successful acquisitions that waited for a connection.
	CanceledAcquireCount int64         // Acquisitions canceled by their context.
}

// Stats returns a concurrency-safe snapshot without acquiring a connection.
// A zero-value Pool returns zero stats. It does not measure current waiters
// or server readiness. Modifying the returned value does not affect the pool.
func (p *Pool) Stats() PoolStats {
	if p.native != nil {
		return p.native.stats()
	}
	if p.pool == nil {
		return PoolStats{}
	}
	s := p.pool.Stat()
	return PoolStats{
		MaxConns: s.MaxConns(), TotalConns: s.TotalConns(),
		AcquiredConns: s.AcquiredConns(), IdleConns: s.IdleConns(),
		ConstructingConns: s.ConstructingConns(), AcquireCount: s.AcquireCount(),
		AcquireDuration: s.AcquireDuration(), EmptyAcquireCount: s.EmptyAcquireCount(),
		CanceledAcquireCount: s.CanceledAcquireCount(),
	}
}

// NewPool ouvre un pool vers le serveur MiracleDB. La config de
// connexion réutilise `buildConnString` et l'initialisation du timeout
// après connexion (= mêmes champs que `Client`). Le dimensionnement du pool (min/max
// conns) suit la DSN ou les défauts pgxpool. Voir NewPoolWithOptions pour
// un dimensionnement explicite.
//
// opts accepts WithQueryObserver.
func NewPool(ctx context.Context, config ConnectionConfig, opts ...Option) (*Pool, error) {
	return newPool(ctx, config, nil, opts)
}

// PoolOptions controls connection counts, not queued requests or process memory.
type PoolOptions struct {
	// MaxConns overrides the DSN/default when positive; zero preserves it.
	MaxConns int32
	// MinConns overrides the DSN minimum, including explicit zero (lazy pool).
	// This is a maintenance target, not a readiness or warmup guarantee.
	MinConns int32
}

// NewPoolWithOptions applies explicit sizing after DSN parsing. Counts must
// be nonnegative and the resulting minimum must not exceed the maximum.
// NewPool retains its existing DSN/default behavior. Connections still use
// the shared statement-timeout initialization; creation does not verify readiness.
// opts accepts WithQueryObserver.
func NewPoolWithOptions(ctx context.Context, config ConnectionConfig, options PoolOptions, opts ...Option) (*Pool, error) {
	return newPool(ctx, config, &options, opts)
}

func newPool(ctx context.Context, config ConnectionConfig, options *PoolOptions, opts []Option) (*Pool, error) {
	observer := collectOptions(opts).observer
	native, err := config.native()
	if err != nil {
		return nil, err
	}
	connString := buildConnString(config)
	poolConfig, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, newConfigError("parsing pool config", err)
	}
	if options != nil {
		if options.MaxConns < 0 || options.MinConns < 0 {
			return nil, &Error{Message: "pool connection counts must be nonnegative"}
		}
		if options.MaxConns > 0 {
			poolConfig.MaxConns = options.MaxConns
		}
		poolConfig.MinConns = options.MinConns
		if poolConfig.MinConns > poolConfig.MaxConns {
			return nil, &Error{Message: "pool MinConns must not exceed effective MaxConns"}
		}
	}
	if err := configureStatementTimeout(poolConfig.ConnConfig, config.StatementTimeoutMillis); err != nil {
		return nil, newError("configuring statement timeout", err)
	}
	if native {
		// Sizing parsed by pgxpool (pool_max_conns / pool_min_conns and
		// defaults), connections opened lazily like pgxpool's.
		pool := &Pool{native: newNativePool(
			ctx, connString, config.StatementTimeoutMillis, poolConfig.MaxConns, poolConfig.MinConns,
			poolConfig.MaxConnLifetime, poolConfig.MaxConnIdleTime,
		), observer: observer}
		pool.listen.observer = observer
		timeout := config.StatementTimeoutMillis
		pool.listen.dial = func(ctx context.Context, deliver func(Notification)) (notifyConn, error) {
			return dialNativeNotify(ctx, connString, timeout, deliver)
		}
		return pool, nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, wrapPgError("creating connection pool", err)
	}
	out := &Pool{pool: pool, observer: observer}
	out.listen.observer = observer
	listenConfig := poolConfig.ConnConfig.Copy()
	out.listen.dial = func(ctx context.Context, deliver func(Notification)) (notifyConn, error) {
		return dialPgNotify(ctx, listenConfig, deliver)
	}
	return out, nil
}

// Query exécute une requête et matérialise les rows. Une connexion est
// acquise puis relâchée automatiquement par le pool.
func (p *Pool) Query(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	if p.observer != nil {
		defer p.observer.finishResult(QueryKindQuery, sql, args, false, time.Now(), &result, &err)
	}
	rows, err := p.rows(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing query", err)
	}
	defer rows.Close()
	return readRows(rows)
}

// Exec exécute un statement sans matérialiser de rows (= INSERT/UPDATE/
// DELETE). Plus rapide quand on n'a pas besoin du RETURNING.
func (p *Pool) Exec(ctx context.Context, sql string, args ...any) (result *QueryResult, err error) {
	if p.observer != nil {
		defer p.observer.finishResult(QueryKindQuery, sql, args, false, time.Now(), &result, &err)
	}
	tag, err := p.execTag(ctx, sql, args)
	if err != nil {
		return nil, wrapPgError("executing statement", err)
	}
	return &QueryResult{
		RowCount: tag.RowsAffected(),
		Command:  commandVerb(tag.String()),
	}, nil
}

// SchemaEntities liste les entités via `SHOW ENTITIES`.
// Cf. Client.SchemaEntities.
func (p *Pool) SchemaEntities(ctx context.Context) ([]SchemaEntity, error) {
	res, err := p.Query(ctx, "SHOW ENTITIES")
	if err != nil {
		return nil, err
	}
	return parseSchemaEntities(res.Rows), nil
}

// SchemaFields liste les champs via `SHOW FIELDS [FROM <entity>]`.
// `entity` vide = toutes. Cf. Client.SchemaFields.
func (p *Pool) SchemaFields(ctx context.Context, entity string) ([]SchemaField, error) {
	sql := "SHOW FIELDS"
	if entity != "" {
		if !identRegex.MatchString(entity) {
			return nil, fmt.Errorf(
				"invalid entity name %q (must match [A-Za-z_][A-Za-z0-9_]*)",
				entity,
			)
		}
		sql = "SHOW FIELDS FROM " + entity
	}
	res, err := p.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	return parseSchemaFields(res.Rows), nil
}

// FindField retourne le champ `field` de `entity`, ou `nil` si absent.
func (p *Pool) FindField(ctx context.Context, entity, field string) (*SchemaField, error) {
	fields, err := p.SchemaFields(ctx, entity)
	if err != nil {
		return nil, err
	}
	for i := range fields {
		if fields[i].Field == field {
			return &fields[i], nil
		}
	}
	return nil, nil
}

// Close ferme le pool et toutes ses connexions. Idempotent côté pgxpool.
func (p *Pool) Close() {
	p.listen.closeAll()
	if p.native != nil {
		p.native.close()
	}
	if p.pool != nil {
		p.pool.Close()
	}
}

// rows runs sql on a pooled connection (pgxpool or native).
func (p *Pool) rows(ctx context.Context, sql string, args []any) (pgx.Rows, error) {
	if p.native != nil {
		return p.native.query(ctx, sql, args)
	}
	if p.pool == nil {
		return nil, errors.New("pool not connected (or already closed)")
	}
	return p.pool.Query(ctx, sql, args...)
}

// execTag runs a statement without rows on a pooled connection.
func (p *Pool) execTag(ctx context.Context, sql string, args []any) (pgconn.CommandTag, error) {
	if p.native != nil {
		return p.native.exec(ctx, sql, args)
	}
	if p.pool == nil {
		return pgconn.CommandTag{}, errors.New("pool not connected (or already closed)")
	}
	return p.pool.Exec(ctx, sql, args...)
}
