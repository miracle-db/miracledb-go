package miracledb

// LISTEN / NOTIFY (docs/guide/sdk-errors-notify-copy.md).
//
// Client.Listen and Pool.Listen open one dedicated connection for as long as
// at least one subscription is open; queries never run on it and
// notifications never arrive on a connection used for queries. A goroutine
// owns that connection: it runs LISTEN / UNLISTEN when asked and otherwise
// waits for notifications (pgconn.WaitForNotification on PostgreSQL, the
// stream-0 NOTIFY frames on the native protocol). It sends nothing while
// idle: it relies on the server pushing NotificationResponse (pgwire) or a
// stream-0 NOTIFY frame (native) to an idle session. Callbacks run on a second
// goroutine, in arrival order, so a slow callback never stalls the
// connection and a callback may call Unlisten or other SDK methods.

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Notification is one NOTIFY received by a subscription.
type Notification struct {
	Channel string
	Payload string
	// PID is the server process id of the notifying session.
	PID uint32
}

// maxChannelBytes is PostgreSQL's identifier limit (NAMEDATALEN - 1).
const maxChannelBytes = 63

// validChannel reports a channel name the SDK accepts:
// [A-Za-z_][A-Za-z0-9_]*, at most 63 bytes.
func validChannel(name string) bool {
	if name == "" || len(name) > maxChannelBytes {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

var errInvalidChannel = &Error{Message: "miracledb: channel name must match [A-Za-z_][A-Za-z0-9_]* (at most 63 bytes)"}

// channelSQL renders a validated channel name in LISTEN / UNLISTEN as a
// quoted identifier, so its case is kept and matches pg_notify, which
// takes the exact text. Validation limits it to [A-Za-z_][A-Za-z0-9_]*, so
// it never contains a double quote.
func channelSQL(name string) string { return `"` + name + `"` }

// errInterrupted ends a wait so the listener goroutine can run a command.
var errInterrupted = errors.New("listener wait interrupted")

// notifyConn is the dedicated connection of a listener.
type notifyConn interface {
	// exec runs one statement; notifications received meanwhile are
	// delivered.
	exec(ctx context.Context, sql string) error
	// wait blocks until a notification was delivered (nil), interrupt was
	// called (errInterrupted) or the connection failed (any other error).
	wait() error
	// interrupt ends the current or next wait. Safe from any goroutine.
	interrupt()
	close() error
}

// pgNotifyConn waits with pgconn.WaitForNotification; cancelling its
// context interrupts the read without closing the connection (pgconn
// treats the resulting timeout as recoverable).
type pgNotifyConn struct {
	conn        *pgx.Conn
	mu          sync.Mutex
	cancel      context.CancelFunc
	interrupted bool
}

func dialPgNotify(ctx context.Context, config *pgx.ConnConfig, deliver func(Notification)) (notifyConn, error) {
	config = config.Copy()
	config.OnNotification = func(_ *pgconn.PgConn, n *pgconn.Notification) {
		deliver(Notification{Channel: n.Channel, Payload: n.Payload, PID: n.PID})
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	return &pgNotifyConn{conn: conn}, nil
}

func (c *pgNotifyConn) exec(ctx context.Context, sql string) error {
	_, err := c.conn.PgConn().Exec(ctx, sql).ReadAll()
	return err
}

func (c *pgNotifyConn) wait() error {
	c.mu.Lock()
	if c.interrupted {
		c.interrupted = false
		c.mu.Unlock()
		return errInterrupted
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.mu.Unlock()
	err := c.conn.PgConn().WaitForNotification(ctx)
	c.mu.Lock()
	c.cancel = nil
	c.interrupted = false
	c.mu.Unlock()
	interrupted := ctx.Err() != nil
	cancel()
	if err != nil && interrupted && !c.conn.IsClosed() {
		return errInterrupted
	}
	return err
}

func (c *pgNotifyConn) interrupt() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
	} else {
		c.interrupted = true
	}
}

func (c *pgNotifyConn) close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.conn.Close(ctx)
}

// nativeNotifyConn waits for a stream-0 frame between statements: it peeks
// one byte with no deadline, and interrupt sets a read deadline in the past
// (a peek consumes nothing, so the frame stream stays intact).
type nativeNotifyConn struct {
	n           *nativeConn
	deliver     func(Notification)
	mu          sync.Mutex
	waiting     bool
	interrupted bool
}

func dialNativeNotify(ctx context.Context, connString string, timeoutMillis int, deliver func(Notification)) (notifyConn, error) {
	n, err := dialNative(ctx, connString)
	if err != nil {
		return nil, err
	}
	if timeoutMillis > 0 {
		if _, err := n.exec(ctx, "SET statement_timeout = "+strconv.Itoa(timeoutMillis), nil); err != nil {
			_ = n.close()
			return nil, err
		}
	}
	return &nativeNotifyConn{n: n, deliver: deliver}, nil
}

func (c *nativeNotifyConn) exec(ctx context.Context, sql string) error {
	_, err := c.n.exec(ctx, sql, nil)
	c.n.mu.Lock()
	received := c.n.notifies
	c.n.notifies = nil
	c.n.mu.Unlock()
	for _, item := range received {
		c.deliver(Notification{Channel: item.Channel, Payload: item.Payload, PID: item.PID})
	}
	return err
}

func (c *nativeNotifyConn) wait() error {
	n := c.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("conn closed")
	}
	_ = n.conn.SetReadDeadline(time.Time{})
	c.mu.Lock()
	if c.interrupted {
		c.interrupted = false
		c.mu.Unlock()
		return errInterrupted
	}
	c.waiting = true
	c.mu.Unlock()
	_, err := n.reader.Peek(1)
	c.mu.Lock()
	c.waiting = false
	c.interrupted = false
	c.mu.Unlock()
	_ = n.conn.SetReadDeadline(time.Time{})
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return errInterrupted
		}
		n.closeLocked()
		return err
	}
	f, body, err := n.readFrame()
	if err != nil {
		n.closeLocked()
		return err
	}
	if f.stream == 0 {
		switch f.kind {
		case kindNotify:
			pid, _ := asInt64(body["pid"])
			channel, _ := body["channel"].(string)
			payload, _ := body["payload"].(string)
			c.deliver(Notification{Channel: channel, Payload: payload, PID: uint32(pid)})
		case kindError:
			n.closeLocked()
			return pgError(body)
		}
	}
	return nil
}

func (c *nativeNotifyConn) interrupt() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiting {
		_ = c.n.conn.SetReadDeadline(time.Now())
	} else {
		c.interrupted = true
	}
}

func (c *nativeNotifyConn) close() error { return c.n.close() }

// Subscription is one Listen callback. Unlisten ends it; closing the client
// or pool ends every subscription.
type Subscription struct {
	hub      *listenHub
	l        *listener
	channel  string
	callback func(Notification)
	// active is guarded by l.mu.
	active bool
	done   chan struct{}
	once   sync.Once
}

// Channel returns the subscribed channel name.
func (s *Subscription) Channel() string { return s.channel }

// Done is closed once the subscription has ended: Unlisten, Close of the
// client or pool, or loss of the dedicated connection (see Err).
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Err returns the error that ended the dedicated connection under this
// subscription, or nil while it runs or after a normal end.
func (s *Subscription) Err() error {
	s.l.mu.Lock()
	defer s.l.mu.Unlock()
	return s.l.err
}

func (s *Subscription) end() { s.once.Do(func() { close(s.done) }) }

// Unlisten ends the subscription: no callback starts after it returns
// (one already running may finish). The last subscription of a channel
// sends UNLISTEN; the last one overall closes the dedicated connection.
// Idempotent.
func (s *Subscription) Unlisten(ctx context.Context) error {
	return s.hub.unlisten(ctx, s)
}

type listenCommand struct {
	ctx    context.Context
	sql    string
	result chan error
}

// listener owns one dedicated connection and its two goroutines.
type listener struct {
	conn notifyConn

	mu       sync.Mutex
	queue    []listenCommand
	closing  bool
	err      error // fatal connection error, set once the loop stops
	subs     map[string][]*Subscription
	loopDone chan struct{}

	// Dispatcher queue: notifications waiting for their callbacks.
	pending  []Notification
	wake     *sync.Cond // on mu
	stopped  bool
	channels map[string]bool // channels with LISTEN sent
}

func newListener(ctx context.Context, dial func(context.Context, func(Notification)) (notifyConn, error)) (*listener, error) {
	l := &listener{
		subs:     map[string][]*Subscription{},
		channels: map[string]bool{},
		loopDone: make(chan struct{}),
	}
	l.wake = sync.NewCond(&l.mu)
	conn, err := dial(ctx, l.deliver)
	if err != nil {
		return nil, err
	}
	l.conn = conn
	go l.loop()
	go l.dispatch()
	return l, nil
}

// deliver queues a notification for the dispatcher. Never blocks.
func (l *listener) deliver(n Notification) {
	l.mu.Lock()
	if !l.stopped {
		l.pending = append(l.pending, n)
		l.wake.Signal()
	}
	l.mu.Unlock()
}

func (l *listener) dispatch() {
	for {
		l.mu.Lock()
		for len(l.pending) == 0 && !l.stopped {
			l.wake.Wait()
		}
		if l.stopped {
			l.pending = nil
			l.mu.Unlock()
			return
		}
		n := l.pending[0]
		l.pending = l.pending[1:]
		subs := append([]*Subscription(nil), l.subs[n.Channel]...)
		l.mu.Unlock()
		for _, sub := range subs {
			l.mu.Lock()
			active := sub.active && !l.stopped
			l.mu.Unlock()
			if active {
				sub.callback(n)
			}
		}
	}
}

func (l *listener) loop() {
	defer close(l.loopDone)
	for {
		l.mu.Lock()
		if l.closing {
			queue := l.queue
			l.queue = nil
			l.mu.Unlock()
			for _, cmd := range queue {
				cmd.result <- errors.New("listener closed")
			}
			_ = l.conn.close()
			return
		}
		if len(l.queue) > 0 {
			cmd := l.queue[0]
			l.queue = l.queue[1:]
			l.mu.Unlock()
			cmd.result <- l.conn.exec(cmd.ctx, cmd.sql)
			continue
		}
		l.mu.Unlock()
		err := l.conn.wait()
		if err == nil || err == errInterrupted {
			continue
		}
		l.mu.Lock()
		l.err = err
		l.closing = true
		l.mu.Unlock()
		l.stop()
	}
}

// run executes sql on the dedicated connection and waits for its result.
func (l *listener) run(ctx context.Context, sql string) error {
	cmd := listenCommand{ctx: ctx, sql: sql, result: make(chan error, 1)}
	l.mu.Lock()
	if l.closing {
		err := l.err
		l.mu.Unlock()
		if err == nil {
			err = errors.New("listener closed")
		}
		return err
	}
	l.queue = append(l.queue, cmd)
	l.mu.Unlock()
	l.conn.interrupt()
	return <-cmd.result
}

// stop ends every subscription and the dispatcher (no wait: a callback may
// be the caller).
func (l *listener) stop() {
	l.mu.Lock()
	l.stopped = true
	var subs []*Subscription
	for _, list := range l.subs {
		subs = append(subs, list...)
	}
	for _, sub := range subs {
		sub.active = false
	}
	l.wake.Broadcast()
	l.mu.Unlock()
	for _, sub := range subs {
		sub.end()
	}
}

// close closes the dedicated connection and waits for the connection
// goroutine (never for a callback).
func (l *listener) close() {
	l.mu.Lock()
	l.closing = true
	l.mu.Unlock()
	l.conn.interrupt()
	<-l.loopDone
	l.stop()
}

func (l *listener) dead() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closing
}

// listenHub holds the listener of a Client or Pool, opened by the first
// subscription and closed after the last one.
type listenHub struct {
	mu     sync.Mutex
	dial   func(context.Context, func(Notification)) (notifyConn, error)
	l      *listener
	closed bool
	// observer is the Client's or Pool's (observe.go): it receives the
	// LISTEN and UNLISTEN statements the application asks for.
	observer queryObserver
}

// runReported sends a LISTEN/UNLISTEN on l and reports it to the observer
// with the error the caller returns (wrapped with context).
func (h *listenHub) runReported(ctx context.Context, l *listener, sql, context string) error {
	var start time.Time
	if h.observer != nil {
		start = time.Now()
	}
	var wrapped error
	if err := l.run(ctx, sql); err != nil {
		wrapped = wrapPgError(context, err)
	}
	if h.observer != nil {
		h.observer.emit(QueryKindQuery, sql, nil, false, start, -1, wrapped)
	}
	return wrapped
}

func (h *listenHub) listen(ctx context.Context, channel string, callback func(Notification)) (*Subscription, error) {
	if callback == nil {
		return nil, &Error{Message: "Listen requires a non-nil callback"}
	}
	if !validChannel(channel) {
		return nil, errInvalidChannel
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.dial == nil {
		return nil, &Error{Message: "client not connected (or already closed)"}
	}
	if h.l != nil && h.l.dead() {
		h.l.close()
		h.l = nil
	}
	if h.l == nil {
		l, err := newListener(ctx, h.dial)
		if err != nil {
			return nil, wrapPgError("opening the LISTEN connection", err)
		}
		h.l = l
	}
	l := h.l
	sub := &Subscription{hub: h, l: l, channel: channel, callback: callback, active: true, done: make(chan struct{})}
	// Registered before LISTEN so nothing received after it is missed.
	l.mu.Lock()
	l.subs[channel] = append(l.subs[channel], sub)
	sent := l.channels[channel]
	l.mu.Unlock()
	if !sent {
		if err := h.runReported(ctx, l, "LISTEN "+channelSQL(channel), "listening"); err != nil {
			h.remove(sub)
			if h.empty() {
				h.l.close()
				h.l = nil
			}
			return nil, err
		}
		l.mu.Lock()
		l.channels[channel] = true
		l.mu.Unlock()
	}
	return sub, nil
}

// remove deactivates sub; true if it was the channel's last subscription.
// Caller holds h.mu.
func (h *listenHub) remove(sub *Subscription) bool {
	l := sub.l
	l.mu.Lock()
	sub.active = false
	list := l.subs[sub.channel]
	for i, other := range list {
		if other == sub {
			list = append(list[:i:i], list[i+1:]...)
			break
		}
	}
	last := len(list) == 0
	if last {
		delete(l.subs, sub.channel)
	} else {
		l.subs[sub.channel] = list
	}
	l.mu.Unlock()
	sub.end()
	return last
}

// empty reports a listener without subscriptions. Caller holds h.mu.
func (h *listenHub) empty() bool {
	if h.l == nil {
		return true
	}
	h.l.mu.Lock()
	defer h.l.mu.Unlock()
	return len(h.l.subs) == 0
}

func (h *listenHub) unlisten(ctx context.Context, sub *Subscription) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	sub.l.mu.Lock()
	active := sub.active
	sub.l.mu.Unlock()
	if !active {
		sub.end()
		return nil
	}
	last := h.remove(sub)
	if h.l != sub.l {
		return nil
	}
	if h.empty() {
		// Closing the connection ends its LISTENs.
		h.l.close()
		h.l = nil
		return nil
	}
	if last {
		sub.l.mu.Lock()
		delete(sub.l.channels, sub.channel)
		sub.l.mu.Unlock()
		if err := h.runReported(ctx, sub.l, "UNLISTEN "+channelSQL(sub.channel), "unlistening"); err != nil {
			return err
		}
	}
	return nil
}

func (h *listenHub) closeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	if h.l != nil {
		h.l.close()
		h.l = nil
	}
}

// notifySQL is the statement of Notify: values bound, never interpolated.
const notifySQL = "SELECT pg_notify($1, $2)"

// Listen subscribes callback to channel and returns the subscription;
// Unlisten ends it. The first subscription opens a dedicated connection
// (same configuration as the client) that stays open while at least one
// subscription is; the client's own connection is never used, so
// notifications arrive as they are sent, even while the client is idle.
// Callbacks run one at a time, in arrival order, on an SDK goroutine; they
// may call Unlisten or other SDK methods. A notification sent inside a
// transaction arrives after its COMMIT, never after a ROLLBACK. The channel
// name is validated ([A-Za-z_][A-Za-z0-9_]*, at most 63 bytes) before any
// SQL; channel names are case-sensitive. Close ends every subscription.
func (c *Client) Listen(ctx context.Context, channel string, callback func(Notification)) (*Subscription, error) {
	return c.listen.listen(ctx, channel, callback)
}

// Notify sends payload on channel with SELECT pg_notify($1, $2) (bound
// values). The channel name is validated like Listen's.
func (c *Client) Notify(ctx context.Context, channel, payload string) error {
	if !validChannel(channel) {
		return errInvalidChannel
	}
	_, err := c.Exec(ctx, notifySQL, channel, payload)
	return err
}

// Listen is Client.Listen for a pool: the dedicated connection is opened in
// addition to the pool's query connections and is never lent for queries.
func (p *Pool) Listen(ctx context.Context, channel string, callback func(Notification)) (*Subscription, error) {
	return p.listen.listen(ctx, channel, callback)
}

// Notify sends payload on channel from a pooled connection, like
// Client.Notify.
func (p *Pool) Notify(ctx context.Context, channel, payload string) error {
	if !validChannel(channel) {
		return errInvalidChannel
	}
	_, err := p.Exec(ctx, notifySQL, channel, payload)
	return err
}
