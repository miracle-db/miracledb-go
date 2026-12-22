package miracledb

// Connection pool for the native protocol, with the behaviour the SDK uses
// from pgxpool: sizing from the DSN (pool_max_conns, pool_min_conns) or
// PoolOptions, acquisition bounded by the context, connections returned to
// the pool only when idle and healthy, transactions pinned to one
// connection with pgx.Tx's commit/rollback contract.

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type nativePool struct {
	connString    string
	timeoutMillis int
	maxConns      int32
	minConns      int32
	maxLifetime   time.Duration
	maxIdleTime   time.Duration
	// slots bounds connections in use (acquired or being opened); total
	// connections (idle included) stay under maxConns, checked under mu.
	slots chan struct{}

	mu           sync.Mutex
	idle         []*nativeConn
	total        int32
	constructing int32
	closed       bool

	acquireCount     atomic.Int64
	acquireNanos     atomic.Int64
	emptyAcquires    atomic.Int64
	canceledAcquires atomic.Int64
}

// pgxpool pings a connection idle for longer than this before reuse.
const nativeIdlePingAfter = time.Second

func newNativePool(ctx context.Context, connString string, timeoutMillis int, maxConns, minConns int32,
	maxLifetime, maxIdleTime time.Duration) *nativePool {
	p := &nativePool{
		connString:    connString,
		timeoutMillis: timeoutMillis,
		maxConns:      maxConns,
		minConns:      minConns,
		maxLifetime:   maxLifetime,
		maxIdleTime:   maxIdleTime,
		slots:         make(chan struct{}, maxConns),
	}
	if minConns > 0 {
		// Warm-up target like pgxpool's MinConns: best effort, in the
		// background, never a readiness guarantee.
		go p.fillMinimum(context.WithoutCancel(ctx))
	}
	return p
}

func (p *nativePool) fillMinimum(ctx context.Context) {
	for i := int32(0); i < p.minConns; i++ {
		select {
		case p.slots <- struct{}{}:
		default:
			return
		}
		conn, err := p.dial(ctx)
		if err == errPoolFull {
			<-p.slots
			return
		}
		if err == nil {
			conn.idleSince = time.Now()
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				_ = conn.close()
				p.dropTotal()
			} else {
				p.idle = append(p.idle, conn)
				p.mu.Unlock()
			}
		}
		<-p.slots
		if err != nil {
			return
		}
	}
}

func (p *nativePool) dropTotal() {
	p.mu.Lock()
	p.total--
	p.mu.Unlock()
}

var errPoolFull = errors.New("native pool: no room for another connection")

// dial opens one configured connection, counted in total; errPoolFull when
// total already is maxConns.
func (p *nativePool) dial(ctx context.Context) (*nativeConn, error) {
	p.mu.Lock()
	if p.total >= p.maxConns {
		p.mu.Unlock()
		return nil, errPoolFull
	}
	p.total++
	p.constructing++
	p.mu.Unlock()
	conn, err := dialNative(ctx, p.connString)
	if err == nil {
		conn.createdAt = time.Now()
	}
	if err == nil && p.timeoutMillis > 0 {
		if _, err = conn.exec(ctx, "SET statement_timeout = "+strconv.Itoa(p.timeoutMillis), nil); err != nil {
			_ = conn.close()
		}
	}
	p.mu.Lock()
	p.constructing--
	if err != nil {
		p.total--
	}
	p.mu.Unlock()
	return conn, err
}

func (p *nativePool) acquire(ctx context.Context) (*nativeConn, error) {
	started := time.Now()
	waited := false
	select {
	case p.slots <- struct{}{}:
	default:
		waited = true
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			p.canceledAcquires.Add(1)
			return nil, ctx.Err()
		}
	}
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			<-p.slots
			return nil, errors.New("closed pool")
		}
		if n := len(p.idle); n > 0 {
			conn := p.idle[n-1]
			p.idle = p.idle[:n-1]
			p.mu.Unlock()
			if !p.healthy(conn) {
				_ = conn.close()
				p.dropTotal()
				continue
			}
			p.record(started, waited)
			return conn, nil
		}
		p.mu.Unlock()
		conn, err := p.dial(ctx)
		if err == errPoolFull {
			// Every connection is idle-but-taken or being returned: retry.
			select {
			case <-ctx.Done():
				<-p.slots
				p.canceledAcquires.Add(1)
				return nil, ctx.Err()
			case <-time.After(time.Millisecond):
			}
			continue
		}
		if err != nil {
			<-p.slots
			if ctx.Err() != nil {
				p.canceledAcquires.Add(1)
			}
			return nil, err
		}
		p.record(started, waited)
		return conn, nil
	}
}

// healthy: open, within its lifetime and idle time, and answering PING
// when it was idle for more than a second (a server restart since).
func (p *nativePool) healthy(conn *nativeConn) bool {
	if conn.isClosed() {
		return false
	}
	now := time.Now()
	if p.maxLifetime > 0 && now.Sub(conn.createdAt) > p.maxLifetime {
		return false
	}
	if p.maxIdleTime > 0 && now.Sub(conn.idleSince) > p.maxIdleTime {
		return false
	}
	if now.Sub(conn.idleSince) > nativeIdlePingAfter {
		return conn.ping(5*time.Second) == nil
	}
	return true
}

func (p *nativePool) record(started time.Time, waited bool) {
	p.acquireCount.Add(1)
	p.acquireNanos.Add(int64(time.Since(started)))
	if waited {
		p.emptyAcquires.Add(1)
	}
}

// release returns conn to the pool when it is open and outside a
// transaction; otherwise it is closed.
func (p *nativePool) release(conn *nativeConn) {
	reusable := !conn.isClosed() && conn.transactionStatus() == "idle"
	conn.idleSince = time.Now()
	p.mu.Lock()
	if reusable && !p.closed {
		p.idle = append(p.idle, conn)
		p.mu.Unlock()
	} else {
		p.total--
		p.mu.Unlock()
		_ = conn.close()
	}
	<-p.slots
}

func (p *nativePool) discard(conn *nativeConn) {
	_ = conn.close()
	p.dropTotal()
	<-p.slots
}

func (p *nativePool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.total -= int32(len(idle))
	p.mu.Unlock()
	for _, conn := range idle {
		_ = conn.close()
	}
}

func (p *nativePool) stats() PoolStats {
	p.mu.Lock()
	idle, total, constructing := int32(len(p.idle)), p.total, p.constructing
	p.mu.Unlock()
	return PoolStats{
		MaxConns:             p.maxConns,
		TotalConns:           total,
		AcquiredConns:        total - idle - constructing,
		IdleConns:            idle,
		ConstructingConns:    constructing,
		AcquireCount:         p.acquireCount.Load(),
		AcquireDuration:      time.Duration(p.acquireNanos.Load()),
		EmptyAcquireCount:    p.emptyAcquires.Load(),
		CanceledAcquireCount: p.canceledAcquires.Load(),
	}
}

// query runs one statement on a pooled connection; the connection goes
// back to the pool when the rows are closed.
func (p *nativePool) query(ctx context.Context, sql string, args []any) (pgx.Rows, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return conn.query(ctx, sql, args, func() { p.release(conn) })
}

func (p *nativePool) exec(ctx context.Context, sql string, args []any) (pgconn.CommandTag, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer p.release(conn)
	result, err := conn.exec(ctx, sql, args)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return result.commandTag(), nil
}

// nativePoolLease pins one connection for a transaction.
type nativePoolLease struct {
	pool *nativePool
	conn *nativeConn
}

func (l *nativePoolLease) Begin(ctx context.Context, beginSQL string) (transactionDriver, error) {
	if _, err := l.conn.exec(ctx, beginSQL, nil); err != nil {
		return nil, err
	}
	return &nativeTx{conn: l.conn}, nil
}

func (l *nativePoolLease) Release()                { l.pool.release(l.conn) }
func (l *nativePoolLease) Discard(context.Context) { l.pool.discard(l.conn) }

// nativeTx follows pgx.Tx: Commit of a failed transaction reports
// ErrTxCommitRollback, any use after Commit or Rollback ErrTxClosed.
type nativeTx struct {
	conn *nativeConn
	done bool
}

func (t *nativeTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if t.done {
		return nil, pgx.ErrTxClosed
	}
	return t.conn.query(ctx, sql, args, nil)
}

func (t *nativeTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if t.done {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	result, err := t.conn.exec(ctx, sql, args)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return result.commandTag(), nil
}

func (t *nativeTx) Commit(ctx context.Context) error {
	if t.done {
		return pgx.ErrTxClosed
	}
	t.done = true
	result, err := t.conn.exec(ctx, "COMMIT", nil)
	if err != nil {
		return err
	}
	if result.tag == "ROLLBACK" {
		return pgx.ErrTxCommitRollback
	}
	return nil
}

func (t *nativeTx) Rollback(ctx context.Context) error {
	if t.done {
		return pgx.ErrTxClosed
	}
	t.done = true
	_, err := t.conn.exec(ctx, "ROLLBACK", nil)
	return err
}
