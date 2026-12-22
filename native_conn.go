package miracledb

// Connection over the MiracleDB native protocol (port 7777). Connection
// parameters (environment variables, sslmode and its TLS fallbacks, hosts)
// are resolved by pgconn.ParseConfig, so a DSN means the same on both
// protocols; only the port defaults to 7777 (or MDB_NATIVE_PORT) instead
// of PGPORT/5432. Results are pgx.Rows decoded by pgx's type map and
// server errors are *pgconn.PgError: the SDK's code paths are the same for
// both protocols.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	nativeDefaultPort = 7777
	nativeALPN        = "miracledb/1"
	nativeMaxFrame    = 256 << 20
	// After CANCEL, how long the statement's answer may take before the
	// connection is closed.
	nativeCancelDrain = 10 * time.Second

	kindHello        = 0x01
	kindAuth         = 0x02
	kindAuthResponse = 0x03
	kindQuerySQL     = 0x10
	kindCancel       = 0x20
	kindPing         = 0x21
	kindGoodbye      = 0x22
	kindHelloAck     = 0x81
	kindAuthContinue = 0x82
	kindAuthOK       = 0x83
	kindReady        = 0x84
	kindColumns      = 0x90
	kindRows         = 0x91
	kindComplete     = 0x92
	kindError        = 0x93
	kindNotice       = 0x94
	kindNotify       = 0x95
	kindPong         = 0xa1
)

// nativeNotification is a LISTEN notification received on stream 0.
type nativeNotification struct {
	PID     uint32
	Channel string
	Payload string
}

type nativeConn struct {
	mu        sync.Mutex
	conn      net.Conn
	reader    *bufio.Reader
	maxFrame  uint32
	nextID    uint32
	typeMap   *pgtype.Map
	txStatus  string
	closed    bool
	sessionID string
	notifies  []nativeNotification
	// Pool bookkeeping.
	createdAt time.Time
	idleSince time.Time
}

// nativeServerError is an ERROR frame: a *pgconn.PgError (reached by
// errors.As like pgx's) plus the frame's retryable flag.
type nativeServerError struct {
	pg           *pgconn.PgError
	retryable    bool
	hasRetryable bool
}

func (e *nativeServerError) Error() string { return e.pg.Error() }
func (e *nativeServerError) Unwrap() error { return e.pg }

func pgError(body map[string]any) error {
	text := func(key string) string {
		s, _ := body[key].(string)
		return s
	}
	out := &nativeServerError{pg: &pgconn.PgError{
		Severity:       text("severity"),
		Code:           text("sqlstate"),
		Message:        text("message"),
		Detail:         text("detail"),
		Hint:           text("hint"),
		ConstraintName: text("constraint"),
		TableName:      text("table"),
		ColumnName:     text("column"),
		SchemaName:     text("schema"),
	}}
	out.retryable, out.hasRetryable = body["retryable"].(bool)
	return out
}

// explicitPort reports whether the DSN names a port (keyword `port`, a
// `host:port` in a URL, or `?port=`); without one the native default
// applies instead of pgconn's 5432.
func explicitPort(connString string) bool {
	if strings.HasPrefix(connString, "postgres://") || strings.HasPrefix(connString, "postgresql://") {
		u, err := url.Parse(connString)
		if err != nil {
			return false
		}
		if u.Query().Get("port") != "" {
			return true
		}
		for _, host := range strings.Split(u.Host, ",") {
			if i := strings.LastIndex(host, ":"); i >= 0 && !strings.HasSuffix(host, "]") && host[i+1:] != "" {
				return true
			}
		}
		return false
	}
	for key := range libpqKeywords(connString) {
		if key == "port" {
			return true
		}
	}
	return false
}

// libpqKeywords splits a keyword/value DSN like libpq: values may be
// single-quoted with backslash escapes.
func libpqKeywords(dsn string) map[string]string {
	out := map[string]string{}
	i := 0
	for i < len(dsn) {
		for i < len(dsn) && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n') {
			i++
		}
		start := i
		for i < len(dsn) && dsn[i] != '=' && dsn[i] != ' ' {
			i++
		}
		key := dsn[start:i]
		for i < len(dsn) && dsn[i] == ' ' {
			i++
		}
		if i >= len(dsn) || dsn[i] != '=' {
			break
		}
		i++
		for i < len(dsn) && dsn[i] == ' ' {
			i++
		}
		var value strings.Builder
		if i < len(dsn) && dsn[i] == '\'' {
			i++
			for i < len(dsn) && dsn[i] != '\'' {
				if dsn[i] == '\\' && i+1 < len(dsn) {
					i++
				}
				value.WriteByte(dsn[i])
				i++
			}
			i++
		} else {
			for i < len(dsn) && dsn[i] != ' ' {
				if dsn[i] == '\\' && i+1 < len(dsn) {
					i++
				}
				value.WriteByte(dsn[i])
				i++
			}
		}
		out[key] = value.String()
	}
	return out
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

type nativeTarget struct {
	host string
	port uint16
	tls  *tls.Config
}

// dialNative connects and authenticates, trying pgconn's targets in order
// (sslmode=prefer: TLS then clear text; allow: the reverse; host lists).
func dialNative(ctx context.Context, connString string) (*nativeConn, error) {
	config, err := pgconn.ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	// A DSN naming ports keeps pgconn's per-host ports; otherwise every
	// host gets the native default.
	override := uint16(0)
	if !explicitPort(connString) {
		override = nativeDefaultPort
		if env := os.Getenv("MDB_NATIVE_PORT"); env != "" {
			p, err := strconv.ParseUint(env, 10, 16)
			if err != nil {
				return nil, fmt.Errorf("invalid MDB_NATIVE_PORT %q", env)
			}
			override = uint16(p)
		}
	}
	portOf := func(port uint16) uint16 {
		if override != 0 {
			return override
		}
		return port
	}
	targets := []nativeTarget{{config.Host, portOf(config.Port), config.TLSConfig}}
	for _, fallback := range config.Fallbacks {
		targets = append(targets, nativeTarget{fallback.Host, portOf(fallback.Port), fallback.TLSConfig})
	}
	channelBinding := config.RuntimeParams["channel_binding"]
	if channelBinding == "" {
		channelBinding = "prefer"
	}
	var last error
	for _, target := range targets {
		if strings.HasPrefix(target.host, "/") {
			last = errors.New("the native protocol needs a TCP host, not a Unix socket")
			continue
		}
		if target.tls == nil && !isLoopbackHost(target.host) {
			// The server refuses clear text off loopback; refusing here
			// keeps the user name and SCRAM away from a peer posing as it.
			if last == nil {
				last = errors.New("the native protocol requires TLS (sslmode) outside loopback addresses")
			}
			continue
		}
		conn, err := openNative(ctx, config, target, channelBinding)
		if err == nil {
			return conn, nil
		}
		last = err
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code != "28000" {
			break // refused by the server itself: final
		}
	}
	return nil, last
}

func openNative(ctx context.Context, config *pgconn.Config, target nativeTarget, channelBinding string) (*nativeConn, error) {
	dialCtx := ctx
	if config.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, config.ConnectTimeout)
		defer cancel()
	}
	var dialer net.Dialer
	raw, err := dialer.DialContext(dialCtx, "tcp", net.JoinHostPort(target.host, strconv.Itoa(int(target.port))))
	if err != nil {
		return nil, err
	}
	conn := raw
	var binding []byte
	if target.tls != nil {
		tlsConfig := target.tls.Clone()
		tlsConfig.NextProtos = []string{nativeALPN}
		secure := tls.Client(raw, tlsConfig)
		if err := secure.HandshakeContext(dialCtx); err != nil {
			raw.Close()
			return nil, err
		}
		state := secure.ConnectionState()
		if state.NegotiatedProtocol != nativeALPN {
			secure.Close()
			return nil, fmt.Errorf("the server did not negotiate ALPN %s", nativeALPN)
		}
		if len(state.PeerCertificates) > 0 {
			binding = tlsServerEndPoint(state.PeerCertificates[0].Raw)
		}
		conn = secure
	}
	n := &nativeConn{
		conn:     conn,
		reader:   bufio.NewReaderSize(conn, 64<<10),
		maxFrame: preAuthMaxSize,
		nextID:   1,
		typeMap:  pgtype.NewMap(),
		txStatus: "idle",
	}
	if deadline, ok := dialCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	// Cancellation without a deadline must interrupt the handshake too.
	stop := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-dialCtx.Done():
			_ = conn.SetDeadline(time.Now())
		case <-stop:
		}
	}()
	err = n.handshake(config, binding, channelBinding, target.tls != nil)
	close(stop)
	<-watcherDone
	if err != nil {
		conn.Close()
		if ctxErr := dialCtx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return n, nil
}

func (n *nativeConn) send(kind byte, stream uint32, body any) error {
	data, err := encodeFrame(kind, stream, body)
	if err != nil {
		return err
	}
	_, err = n.conn.Write(data)
	return err
}

func (n *nativeConn) readFrame() (frame, map[string]any, error) {
	var header [4]byte
	if _, err := io.ReadFull(n.reader, header[:]); err != nil {
		return frame{}, nil, err
	}
	length, err := frameLength(header[:], n.maxFrame)
	if err != nil {
		return frame{}, nil, err
	}
	// Read as the bytes arrive: a peer announcing a large frame must
	// actually send it before memory is spent on it.
	var buf bytes.Buffer
	if length > 64<<10 {
		buf.Grow(64 << 10)
	} else {
		buf.Grow(int(length))
	}
	if _, err := io.CopyN(&buf, n.reader, int64(length)); err != nil {
		return frame{}, nil, err
	}
	payload := buf.Bytes()
	f, err := parseFrame(payload)
	if err != nil {
		return frame{}, nil, err
	}
	value, err := cborUnmarshal(f.body)
	if err != nil {
		return frame{}, nil, err
	}
	body, ok := value.(map[string]any)
	if !ok {
		return frame{}, nil, cborErrorf("message body is not a map")
	}
	return f, body, nil
}

// handshakeFrame reads the next stream-0 frame of the handshake.
func (n *nativeConn) handshakeFrame(want byte) (map[string]any, error) {
	f, body, err := n.readFrame()
	if err != nil {
		return nil, err
	}
	if f.kind == kindError {
		return nil, pgError(body)
	}
	if f.kind != want {
		return nil, fmt.Errorf("native protocol: expected message %#x, got %#x", want, f.kind)
	}
	return body, nil
}

func (n *nativeConn) handshake(config *pgconn.Config, binding []byte, channelBinding string, secure bool) error {
	hello := map[string]any{
		"magic":    "MDB",
		"versions": []any{int64(1)},
		"client":   map[string]any{"name": applicationName(config), "version": "1"},
		"user":     config.User,
	}
	if config.Database != "" {
		hello["database"] = config.Database
	}
	if err := n.send(kindHello, 0, hello); err != nil {
		return err
	}
	ack, err := n.handshakeFrame(kindHelloAck)
	if err != nil {
		return err
	}
	limits, _ := ack["limits"].(map[string]any)
	maxFrame, ok := asInt64(limits["max_frame_bytes"])
	if !ok || maxFrame < preAuthMaxSize || maxFrame > nativeMaxFrame {
		return cborErrorf("invalid frame limit %v", limits["max_frame_bytes"])
	}
	var offered []string
	if list, ok := ack["auth"].([]any); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				offered = append(offered, s)
			}
		}
	}
	requireAuth := config.RuntimeParams["require_auth"]
	if len(offered) == 0 {
		if channelBinding == "require" {
			return errors.New("channel binding required, but the server authenticated the client without channel binding")
		}
		if err := checkRequireAuth(requireAuth, "none"); err != nil {
			return err
		}
	} else {
		if err := checkRequireAuth(requireAuth, "scram-sha-256"); err != nil {
			return err
		}
		if config.Password == "" {
			return errors.New("the server requires a password")
		}
		mechanism, err := chooseScramMechanism(offered, binding, channelBinding)
		if err != nil {
			return err
		}
		client, err := newScramClient(mechanism, config.Password, binding, secure && binding != nil && channelBinding != "disable")
		if err != nil {
			return err
		}
		if err := n.send(kindAuth, 0, map[string]any{"mechanism": mechanism, "data": client.first()}); err != nil {
			return err
		}
		first, err := n.handshakeFrame(kindAuthContinue)
		if err != nil {
			return err
		}
		serverFirst, _ := first["data"].([]byte)
		response, err := client.final(serverFirst)
		if err != nil {
			return err
		}
		if err := n.send(kindAuthResponse, 0, map[string]any{"data": response}); err != nil {
			return err
		}
		final, err := n.handshakeFrame(kindAuthOK)
		if err != nil {
			return err
		}
		serverFinal, _ := final["data"].([]byte)
		if err := client.verify(serverFinal); err != nil {
			return err
		}
	}
	ready, err := n.handshakeFrame(kindReady)
	if err != nil {
		return err
	}
	n.sessionID, _ = ready["session_id"].(string)
	n.maxFrame = uint32(maxFrame)
	return nil
}

// checkRequireAuth applies libpq's require_auth: accepted methods, or
// refused ones written !method.
func checkRequireAuth(requireAuth, method string) error {
	if requireAuth == "" {
		return nil
	}
	accepted, refused := map[string]bool{}, map[string]bool{}
	for _, m := range strings.Split(requireAuth, ",") {
		m = strings.TrimSpace(m)
		if name, ok := strings.CutPrefix(m, "!"); ok {
			refused[name] = true
		} else if m != "" {
			accepted[m] = true
		}
	}
	if refused[method] || (len(accepted) > 0 && !accepted[method]) {
		return fmt.Errorf("authentication method %q refused by require_auth=%q", method, requireAuth)
	}
	return nil
}

func applicationName(config *pgconn.Config) string {
	if name := config.RuntimeParams["application_name"]; name != "" {
		return name
	}
	return "miracledb-go"
}

// nativeResult is a statement's completion: its tag and row count.
type nativeResult struct {
	tag   string
	count *int64
}

// commandTag rebuilds PostgreSQL's tag: the count after the verb whenever
// the server gives one, INSERT with its legacy OID 0.
func (r *nativeResult) commandTag() pgconn.CommandTag {
	if r.count == nil {
		return pgconn.NewCommandTag(r.tag)
	}
	if r.tag == "INSERT" {
		return pgconn.NewCommandTag(fmt.Sprintf("INSERT 0 %d", *r.count))
	}
	return pgconn.NewCommandTag(fmt.Sprintf("%s %d", r.tag, *r.count))
}

// Stream ids are odd and increasing; past this the connection retires
// (closed after the statement) instead of wrapping.
const nativeLastStream = math.MaxUint32 - 2

// nativeStream is one statement in flight. It holds n.mu from start to
// finish: one statement at a time per connection. Rows are read from the
// socket as the caller iterates (QueryEach streams, nothing accumulates).
type nativeStream struct {
	n           *nativeConn
	ctx         context.Context
	stream      uint32
	stop        chan struct{}
	cancelled   chan struct{}
	watcherDone chan struct{}
	columns     []map[string]any
	batch       [][]any
	next        int
	result      *nativeResult
	err         error
	done        bool
	finished    bool
	release     func()
}

// start sends sql and reads up to its column list (or its completion /
// error), so errors of the statement itself are returned here.
func (n *nativeConn) start(ctx context.Context, sql string, args []any) (*nativeStream, error) {
	if len(args) > 0 {
		if rewriter, ok := args[0].(pgx.QueryRewriter); ok {
			var err error
			sql, args, err = rewriter.RewriteQuery(ctx, nil, sql, args[1:])
			if err != nil {
				return nil, err
			}
		}
	}
	params := make([]any, len(args))
	for i, arg := range args {
		value, err := encodeNativeParam(n.typeMap, arg)
		if err != nil {
			return nil, fmt.Errorf("encoding parameter $%d: %w", i+1, err)
		}
		params[i] = value
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, errors.New("conn closed")
	}
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	s := &nativeStream{
		n:           n,
		ctx:         ctx,
		stream:      n.nextID,
		stop:        make(chan struct{}),
		cancelled:   make(chan struct{}),
		watcherDone: make(chan struct{}),
	}
	n.nextID += 2
	message := map[string]any{"sql": sql}
	if len(params) > 0 {
		message["params"] = params
	}
	if err := n.send(kindQuerySQL, s.stream, message); err != nil {
		n.closeLocked()
		n.mu.Unlock()
		return nil, err
	}
	go func() {
		defer close(s.watcherDone)
		select {
		case <-ctx.Done():
			close(s.cancelled)
			_ = n.send(kindCancel, 0, map[string]any{"stream": int64(s.stream)})
			_ = n.conn.SetReadDeadline(time.Now().Add(nativeCancelDrain))
		case <-s.stop:
		}
	}()
	// Up to the column list, the completion or the error.
	for s.columns == nil && !s.done {
		if !s.read() {
			break
		}
	}
	if s.err != nil && s.columns == nil {
		err := s.err
		s.finish()
		return nil, err
	}
	return s, nil
}

// read processes one frame; false once the statement ended (or failed).
func (s *nativeStream) read() bool {
	if s.done {
		return false
	}
	n := s.n
	f, body, err := n.readFrame()
	if err != nil {
		n.closed = true
		s.fail(err)
		return false
	}
	if f.stream == 0 {
		switch f.kind {
		case kindNotify:
			pid, _ := asInt64(body["pid"])
			channel, _ := body["channel"].(string)
			payload, _ := body["payload"].(string)
			n.notifies = append(n.notifies, nativeNotification{uint32(pid), channel, payload})
			// Nothing in the SDK drains notifications: keep the latest.
			if len(n.notifies) > 1000 {
				n.notifies = append([]nativeNotification(nil), n.notifies[len(n.notifies)-1000:]...)
			}
		case kindError:
			n.closed = true
			s.fail(pgError(body))
			return false
		}
		return true
	}
	if f.stream != s.stream {
		return true
	}
	switch f.kind {
	case kindColumns:
		s.columns = []map[string]any{}
		if list, ok := body["columns"].([]any); ok {
			for _, item := range list {
				column, _ := item.(map[string]any)
				s.columns = append(s.columns, column)
			}
		}
	case kindRows:
		s.batch = s.batch[:0]
		s.next = 0
		if list, ok := body["rows"].([]any); ok {
			for _, item := range list {
				row, _ := item.([]any)
				s.batch = append(s.batch, row)
			}
		}
	case kindComplete:
		s.result = &nativeResult{}
		s.result.tag, _ = body["tag"].(string)
		if count, ok := asInt64(body["affected"]); ok {
			s.result.count = &count
		}
		if status, ok := body["transaction"].(string); ok {
			n.txStatus = status
		}
		s.done = true
		return false
	case kindError:
		if status, ok := body["transaction"].(string); ok {
			n.txStatus = status
		}
		s.fail(pgError(body))
		return false
	}
	return true
}

func (s *nativeStream) fail(err error) {
	s.done = true
	if s.err == nil {
		s.err = err
	}
}

// nextRow returns the next row, reading frames as needed.
func (s *nativeStream) nextRow() ([]any, bool) {
	for {
		if s.next < len(s.batch) {
			row := s.batch[s.next]
			s.next++
			return row, true
		}
		if !s.read() {
			return nil, false
		}
	}
}

// finish drains what is left of the answer (cancelling it if the caller
// stopped early), restores the connection and releases it. A statement
// error keeps the connection; anything else closes it.
func (s *nativeStream) finish() {
	if s.finished {
		return
	}
	s.finished = true
	n := s.n
	if !s.done && !n.closed {
		_ = n.send(kindCancel, 0, map[string]any{"stream": int64(s.stream)})
		_ = n.conn.SetReadDeadline(time.Now().Add(nativeCancelDrain))
		for s.read() {
		}
		var pgErr *pgconn.PgError
		if s.err != nil && errors.As(s.err, &pgErr) && pgErr.Code == "57014" {
			s.err = nil // our own cancellation of the rest
		}
	}
	close(s.stop)
	// The watcher must be gone before the next statement: it could still
	// set a read deadline.
	<-s.watcherDone
	select {
	case <-s.cancelled:
		var pgErr *pgconn.PgError
		if s.err != nil && !errors.As(s.err, &pgErr) {
			n.closeLocked()
		}
		s.err = s.ctx.Err()
	default:
	}
	if !n.closed {
		_ = n.conn.SetReadDeadline(time.Time{})
	}
	var pgErr *pgconn.PgError
	if s.err != nil && !errors.As(s.err, &pgErr) && !errors.Is(s.err, context.Canceled) &&
		!errors.Is(s.err, context.DeadlineExceeded) {
		n.closeLocked()
	}
	if n.closed || s.stream >= nativeLastStream {
		n.closeLocked()
	}
	n.mu.Unlock()
	if s.release != nil {
		s.release()
	}
}

// exec runs one statement without rows of interest. On context
// cancellation the statement is cancelled on the server and its answer
// awaited (at most nativeCancelDrain) before the connection is reused;
// otherwise the connection is closed, like pgx does.
func (n *nativeConn) exec(ctx context.Context, sql string, args []any) (*nativeResult, error) {
	s, err := n.start(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	for {
		if _, ok := s.nextRow(); !ok {
			break
		}
	}
	s.finish()
	if s.err != nil {
		return nil, s.err
	}
	return s.result, nil
}

func (n *nativeConn) closeLocked() {
	n.closed = true
	if n.conn != nil {
		_ = n.conn.Close()
	}
}

func (n *nativeConn) isClosed() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.closed
}

func (n *nativeConn) transactionStatus() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.txStatus
}

// ping checks the connection with PING / PONG within timeout.
func (n *nativeConn) ping(timeout time.Duration) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("conn closed")
	}
	_ = n.conn.SetDeadline(time.Now().Add(timeout))
	defer func() {
		if !n.closed {
			_ = n.conn.SetDeadline(time.Time{})
		}
	}()
	if err := n.send(kindPing, 0, map[string]any{}); err != nil {
		n.closeLocked()
		return err
	}
	for {
		f, _, err := n.readFrame()
		if err != nil {
			n.closeLocked()
			return err
		}
		if f.stream == 0 && f.kind == kindPong {
			return nil
		}
	}
}

func (n *nativeConn) close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		if n.conn != nil {
			_ = n.conn.Close()
		}
		return nil
	}
	n.closed = true
	_ = n.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_ = n.send(kindGoodbye, 0, map[string]any{})
	return n.conn.Close()
}

// query runs sql and returns its rows as pgx.Rows, read as iterated;
// release (may be nil) runs once the rows are closed.
func (n *nativeConn) query(ctx context.Context, sql string, args []any, release func()) (pgx.Rows, error) {
	s, err := n.start(ctx, sql, args)
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	s.release = release
	return newNativeRows(n.typeMap, s), nil
}

// nativeRows streams a result with pgx.Rows' interface.
type nativeRows struct {
	typeMap *pgtype.Map
	fields  []pgconn.FieldDescription
	types   []string
	stream  *nativeStream
	current [][]byte
	err     error
	closed  bool
}

func newNativeRows(m *pgtype.Map, s *nativeStream) *nativeRows {
	rows := &nativeRows{typeMap: m, stream: s}
	for _, column := range s.columns {
		name, _ := column["name"].(string)
		typeName, _ := column["type"].(string)
		rows.fields = append(rows.fields, pgconn.FieldDescription{
			Name:         name,
			DataTypeOID:  nativeOID(typeName),
			DataTypeSize: -1,
			TypeModifier: -1,
			Format:       pgtype.TextFormatCode,
		})
		rows.types = append(rows.types, typeName)
	}
	return rows
}

func (r *nativeRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	r.stream.finish()
	if r.err == nil {
		r.err = r.stream.err
	}
}

func (r *nativeRows) Err() error { return r.err }

func (r *nativeRows) CommandTag() pgconn.CommandTag {
	if r.stream.result == nil {
		return pgconn.CommandTag{}
	}
	return r.stream.result.commandTag()
}

func (r *nativeRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }
func (r *nativeRows) RawValues() [][]byte                          { return r.current }
func (r *nativeRows) Conn() *pgx.Conn                              { return nil }

func (r *nativeRows) Next() bool {
	if r.closed || r.err != nil {
		return false
	}
	row, ok := r.stream.nextRow()
	if !ok {
		r.Close()
		return false
	}
	r.current = make([][]byte, len(r.types))
	for i, typeName := range r.types {
		if i < len(row) {
			r.current[i] = nativeText(typeName, row[i])
		}
	}
	return true
}

func (r *nativeRows) Values() ([]any, error) {
	values := make([]any, len(r.current))
	for i, text := range r.current {
		value, err := decodeNativeValue(r.typeMap, r.fields[i].DataTypeOID, text)
		if err != nil {
			r.err = err
			return nil, err
		}
		values[i] = value
	}
	return values, nil
}

func (r *nativeRows) Scan(dest ...any) error {
	if len(dest) != len(r.current) {
		r.err = fmt.Errorf("number of field descriptions must equal number of destinations, got %d and %d", len(r.current), len(dest))
		return r.err
	}
	for i, text := range r.current {
		if dest[i] == nil {
			continue
		}
		if err := r.typeMap.Scan(r.fields[i].DataTypeOID, pgtype.TextFormatCode, text, dest[i]); err != nil {
			r.err = pgx.ScanArgError{ColumnIndex: i, Err: err}
			return r.err
		}
	}
	return nil
}
