// package core contains the core WebSocket hub, connection lifecycle, and manager logic.
package core

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"encoding/json"
	"github.com/gorilla/websocket"
	"github.com/thanhbvha/go-common/v2/logger"
	panicrecovery "github.com/thanhbvha/go-common/v2/recovery"
	"github.com/thanhbvha/go-common/v2/websocket/internal/wsrecovery"
	"github.com/thanhbvha/go-common/v2/websocket/limiter"
	"github.com/thanhbvha/go-common/v2/websocket/routing"
)

const (
	// Connection constants for high-performance tuning
	writeWait            = 10 * time.Second
	pongWait             = 60 * time.Second
	pingPeriod           = (pongWait * 9) / 10
	maxMessageSize       = 1024 // 1024 bytes
	defaultSendQueueSize = 256
	maxPendingHandlers   = 64
)

var (
	nextConnectionID    atomic.Uint64
	ErrConnectionClosed = errors.New("websocket connection closed")
	ErrSendQueueFull    = errors.New("websocket send queue full")
	ErrDrainIncomplete  = errors.New("websocket outbound drain incomplete")
)

// Conn defines a generic WebSocket connection interface to support multiple HTTP frameworks.
type Conn interface {
	// ReadMessage reads a single message from the connection.
	ReadMessage() (messageType int, p []byte, err error)
	// WriteMessage writes a single message to the connection.
	WriteMessage(messageType int, data []byte) error
	// SetReadLimit sets the maximum size in bytes for a message read from the peer.
	SetReadLimit(limit int64)
	// SetReadDeadline sets the read deadline on the underlying network connection.
	SetReadDeadline(t time.Time) error
	// SetWriteDeadline sets the write deadline on the underlying network connection.
	SetWriteDeadline(t time.Time) error
	// SetPongHandler sets the handler for pong messages received from the peer.
	SetPongHandler(h func(string) error)
	// Close closes the underlying network connection.
	Close() error
}

// Connection represents an active WebSocket client session with thread-safe send channels and metadata.
type Connection struct {
	conn                  Conn
	send                  chan []byte
	shard                 *Shard
	userID                string
	shardID               string
	clientIP              string
	lastPing              time.Time
	mu                    sync.RWMutex
	lifecycleMu           sync.RWMutex
	ctx                   context.Context
	cancel                context.CancelFunc
	closeOnce             sync.Once
	closeScheduled        atomic.Bool
	closedDone            chan struct{}
	drainSignal           chan struct{}
	draining              atomic.Bool
	drainRecorded         sync.Once
	outboundPending       atomic.Int64
	runOnce               sync.Once
	unregisterOnce        sync.Once
	pumps                 sync.WaitGroup
	writerDone            chan struct{}
	done                  chan struct{}
	nodeID                string
	requestID             string
	connectionID          string
	config                *ManagerConfig
	messageLimiter        *limiter.RateLimiter
	byteLimiter           *limiter.RateLimiter
	pendingHandlers       atomic.Int32
	handlerScope          *HandlerScope
	malformedMessages     atomic.Uint64
	inboundDrops          atomic.Uint64
	consecutiveDrops      atomic.Int32
	closeFrame            atomic.Pointer[[]byte] // set by requestClose, sent by the writer
	consecutiveViolations atomic.Int32
	lastErrorEnvelope     atomic.Int64 // unix nanos of the last error notice sent
	started               atomic.Bool
	identity              Identity
	roomOperationMu       sync.Mutex // serializes room I/O for this connection, never shard state
	roomsMu               sync.Mutex
	rooms                 map[string]struct{}
	quotaKeys             []quotaKey
	location              *routing.Location
}

// NewConnection instantiates a Connection session wrapper.
func NewConnection(conn Conn, shard *Shard, userID, shardID, clientIP, nodeID, requestID string) *Connection {
	if conn == nil {
		logger.ErrorAsync("CRITICAL: WebSocket connection is nil in NewConnection!")
		return nil
	}

	if shard == nil {
		logger.ErrorAsync("CRITICAL: Shard is nil in NewConnection!")
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	config := &shard.config

	return &Connection{
		conn:           conn,
		send:           make(chan []byte, config.SendQueueSize),
		shard:          shard,
		userID:         userID,
		shardID:        shardID,
		clientIP:       clientIP,
		nodeID:         nodeID,
		requestID:      requestID,
		connectionID:   strconv.FormatUint(nextConnectionID.Add(1), 10),
		config:         config,
		handlerScope:   NewHandlerScope(config.MaxLiveHandlersPerConnection),
		identity:       Identity{UserID: userID},
		rooms:          make(map[string]struct{}),
		messageLimiter: limiter.NewRateLimiter(config.MessagesPerSecond, config.MessageBurst),
		byteLimiter:    limiter.NewRateLimiter(config.BytesPerSecond, config.ByteBurst),
		lastPing:       time.Now(),
		ctx:            ctx,
		cancel:         cancel,
		writerDone:     make(chan struct{}),
		closedDone:     make(chan struct{}),
		drainSignal:    make(chan struct{}),
		done:           make(chan struct{}),
	}
}

func (c *Connection) setIdentity(identity Identity) { c.identity = identity }
func (c *Connection) Identity() Identity            { return c.identity }

func (c *Connection) addRoom(roomID string) bool {
	c.roomsMu.Lock()
	defer c.roomsMu.Unlock()
	if _, ok := c.rooms[roomID]; ok {
		return true
	}
	if len(c.rooms) >= c.config.MaxRoomsPerConnection {
		return false
	}
	c.rooms[roomID] = struct{}{}
	return true
}
func (c *Connection) removeRoom(roomID string) {
	c.roomsMu.Lock()
	delete(c.rooms, roomID)
	c.roomsMu.Unlock()
}

// CloseSessionSuperseded is the application close code sent to a session that
// was replaced by a newer one for the same identity (4000-4999 is private use).
const CloseSessionSuperseded = 4000

// Close signals connection shutdown. It is idempotent and deliberately does
// not wait for the read/write pumps, so it is safe to call from either pump.
func (c *Connection) Close(reason string) {
	c.closeOnce.Do(func() {
		defer close(c.closedDone)
		if !c.config.DisableLifecycleLogging {
			logLifecycle("Closing connection", "reason", reason, "userID", c.userID, "shardID", c.shardID, "clientIP", c.clientIP, "requestID", c.requestID)
		}
		c.lifecycleMu.Lock()
		c.cancel()
		c.lifecycleMu.Unlock()
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

// requestClose ends the session without blocking the caller. The writer, the
// only goroutine allowed to write, sends a close frame with code (1008 policy,
// 1013 overloaded, 1001 going away) before the socket is closed, so the client
// sees why instead of 1006. If the writer is not running or stuck on a dead
// peer, the socket is closed after WriteWait regardless.
//
// code 0 means the writer is presumed stuck: close at once, send no frame.
func (c *Connection) requestClose(code int, reason string) {
	if c.closeScheduled.CompareAndSwap(false, true) {
		if code == 0 {
			c.lifecycleMu.Lock()
			c.cancel()
			c.lifecycleMu.Unlock()
			go c.Close(reason)
			return
		}
		frame := websocket.FormatCloseMessage(code, reason)
		c.closeFrame.Store(&frame)
		c.lifecycleMu.Lock()
		c.cancel()
		c.lifecycleMu.Unlock()
		go func() {
			timer := time.NewTimer(c.config.WriteWait)
			defer timer.Stop()
			select {
			case <-c.writerDone:
			case <-c.closedDone: // closed by another path; do not linger for WriteWait
			case <-timer.C:
			}
			c.Close(reason)
		}()
	}
}

// violation records a client protocol/rate violation and disconnects a client
// that keeps violating without sending anything valid in between.
func (c *Connection) violation(code string) {
	n := c.consecutiveViolations.Add(1)
	if n >= c.config.MaxViolations {
		c.requestClose(websocket.ClosePolicyViolation, "Too many protocol violations")
		return
	}
	// At most one envelope per second so a flood cannot turn into an echo flood.
	now := time.Now().UnixNano()
	last := c.lastErrorEnvelope.Load()
	if now-last >= int64(time.Second) && c.lastErrorEnvelope.CompareAndSwap(last, now) {
		c.sendQuiet([]byte(`{"type":"error","data":{"code":"` + code + `"}}`))
	}
}

// sendQuiet queues a server notice without slow-consumer accounting: a full
// queue drops the notice instead of counting against the client.
func (c *Connection) sendQuiet(message []byte) {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	if c.draining.Load() || c.ctx.Err() != nil {
		return
	}
	c.outboundPending.Add(1)
	select {
	case c.send <- message:
	default:
		c.outboundPending.Add(-1)
	}
}

// reject refuses a connection that is being admitted. If the pumps were never
// started there is no writer, so this claims the right to write: the close frame
// is sent from a short-lived goroutine (callers may hold accounting locks) and
// the socket is closed after. If the pumps already run, the writer sends it.
func (c *Connection) reject(code int, reason string) {
	claimed := false
	c.runOnce.Do(func() { claimed = true })
	if !claimed {
		c.requestClose(code, reason)
		return
	}
	c.lifecycleMu.Lock()
	c.cancel()
	c.lifecycleMu.Unlock()
	go func() {
		writeCloseFrame(c.conn, c.config.WriteWait, code, reason)
		c.Close(reason)
	}()
}

// rejectAndWait is reject for callers that hold no locks and need the socket
// closed on return. Bounded by WriteWait plus the close itself.
func (c *Connection) rejectAndWait(code int, reason string) {
	c.reject(code, reason)
	<-c.closedDone
}

// writeCloseFrame best-effort sends a close frame on a connection that has no
// writer goroutine.
func writeCloseFrame(conn Conn, wait time.Duration, code int, reason string) {
	if conn != nil && conn.SetWriteDeadline(time.Now().Add(wait)) == nil {
		_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason))
	}
}

func (c *Connection) beginDrain() {
	c.lifecycleMu.Lock()
	if c.draining.CompareAndSwap(false, true) {
		close(c.drainSignal)
	}
	c.lifecycleMu.Unlock()
}

// Drain stops outbound admission, flushes accepted messages in FIFO order and
// closes the socket. Expiration forces close without waiting on network I/O.
// It does not acknowledge client receipt or work outside the outbound queue.
func (c *Connection) Drain(ctx context.Context) (err error) {
	c.beginDrain()
	defer func() {
		pending := int(c.outboundPending.Load())
		if err == nil && pending > 0 {
			err = ErrDrainIncomplete
		}
		c.drainRecorded.Do(func() {
			if observer, ok := c.shard.observer().(DrainObserver); ok {
				observer.ConnectionDrained(pending, err != nil)
			}
		})
	}()
	// Registration can race shutdown before HandleIdentityConnection calls Run.
	// Starting the pumps here also flushes messages accepted in that window.
	c.runOnce.Do(c.start)
	select {
	case <-c.writerDone:
		if err := ctx.Err(); err != nil {
			return err
		}
		// A blocked Close can finish after the deadline but before cancellation propagates.
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		return nil
	case <-ctx.Done():
		c.requestClose(0, "Outbound drain deadline")
		return ctx.Err()
	}
}

// IsClosed reports whether this Connection session has been marked as closed.
func (c *Connection) IsClosed() bool {
	select {
	case <-c.ctx.Done():
		return true
	default:
		return false
	}
}

// Run starts exactly one read pump and one write pump, then blocks until both
// have exited and the connection has been submitted for unregistration.
func (c *Connection) Run() {
	c.runOnce.Do(c.start)
	<-c.done
}

func (c *Connection) start() {
	c.started.Store(true)
	c.pumps.Add(2)
	go func() {
		defer c.pumps.Done()
		defer func() {
			// requestClose closes the socket itself after the writer sent its close frame.
			if !c.closeScheduled.Load() {
				c.Close("readPump finished")
			}
		}()
		c.readPump()
	}()
	go func() {
		defer c.pumps.Done()
		defer close(c.writerDone)
		defer c.Close("writePump finished")
		c.writePump()
	}()
	go func() {
		c.pumps.Wait()
		c.unregisterOnce.Do(func() {
			c.shard.removeConnection(c, "Connection lifecycle finished")
		})
		close(c.done)
	}()
}

func (c *Connection) hasStarted() bool { return c.started.Load() }

// Wait blocks until the complete connection lifecycle has finished or ctx is
// canceled. Run must have been called for lifecycle completion to occur.
func (c *Connection) Wait(ctx context.Context) error {
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CloseAndWait signals shutdown and waits for lifecycle completion.
func (c *Connection) CloseAndWait(ctx context.Context, reason string) error {
	c.Close(reason)
	return c.Wait(ctx)
}

// readPump pumps messages from the websocket connection to the shard.
// The application runs readPump in a per-connection goroutine.
func (c *Connection) readPump() {
	defer panicrecovery.Catch(wsrecovery.Handler(c.recoveryMetadata("core.read_pump")))

	c.conn.SetReadLimit(c.config.MaxMessageBytes)
	if err := c.conn.SetReadDeadline(time.Now().Add(c.config.PongWait)); err != nil {
		logger.ErrorAsync("Failed to set WebSocket read deadline", "error", err, "userID", c.userID)
		return
	}
	c.conn.SetPongHandler(func(string) error {
		if err := c.conn.SetReadDeadline(time.Now().Add(c.config.PongWait)); err != nil {
			return err
		}
		c.mu.Lock()
		c.lastPing = time.Now()
		c.mu.Unlock()
		return nil
	})

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			if c.conn == nil {
				logger.ErrorAsync("readPump CRITICAL: c.conn is nil before read", "userID", c.userID)
				return
			}

			mt, message, err := c.conn.ReadMessage()
			if err != nil {
				if isUnexpectedReadClose(err) {
					logger.ErrorAsync("WebSocket read error (unexpected close)", "error", err, "userID", c.userID, "clientIP", c.clientIP)
				}
				return
			}

			if mt != websocket.TextMessage && mt != websocket.BinaryMessage {
				continue
			}

			c.shard.observer().InboundMessage(len(message))
			if c.draining.Load() {
				continue
			}
			if !c.messageLimiter.Allow() || !c.byteLimiter.AllowN(int64(len(message))) {
				c.inboundDrops.Add(1)
				c.violation("rate_limited")
				continue
			}
			ev := &EventMessage{Conn: c, Raw: bytes.Clone(message), queuedAt: time.Now()}
			select {
			case c.shard.incomingMessage <- ev:
			default:
				c.inboundDrops.Add(1)
			}
		}
	}
}

func isUnexpectedReadClose(err error) bool {
	var closeError *websocket.CloseError
	if !errors.As(err, &closeError) {
		return true
	}
	return closeError.Code != websocket.CloseNormalClosure && closeError.Code != websocket.CloseGoingAway
}

func (c *Connection) tryAcquireHandler() bool {
	for {
		current := c.pendingHandlers.Load()
		if current >= c.config.MaxPendingHandlers {
			c.inboundDrops.Add(1)
			return false
		}
		if c.pendingHandlers.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func (c *Connection) releaseHandler() { c.pendingHandlers.Add(-1) }

// writePump pumps messages from the send channel to the websocket connection.
// A goroutine running writePump is started for each connection.
func (c *Connection) writePump() {
	ticker := time.NewTicker(c.config.PingPeriod)
	defer ticker.Stop()
	defer panicrecovery.Catch(wsrecovery.Handler(c.recoveryMetadata("core.write_pump")))

	for {
		select {
		case <-c.ctx.Done():
			if frame := c.closeFrame.Load(); frame != nil && c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)) == nil {
				_ = c.conn.WriteMessage(websocket.CloseMessage, *frame)
			}
			return
		case <-c.drainSignal:
			for {
				select {
				case message := <-c.send:
					if !c.writeOutbound(message) {
						return
					}
				default:
					if c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)) == nil {
						_ = c.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "Server draining"))
					}
					return
				}
			}
		case message := <-c.send:
			if !c.writeOutbound(message) {
				return
			}

		case <-ticker.C:
			if err := c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)); err != nil {
				logger.ErrorAsync("Failed to set WebSocket ping deadline", "error", err, "userID", c.userID)
				return
			}
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				logger.ErrorAsync("Error sending ping message", "error", err, "userID", c.userID)
				return
			}
		}
	}
}

func (c *Connection) writeOutbound(message []byte) bool {
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)); err != nil {
		return false
	}
	if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
		logger.ErrorAsync("Error writing WebSocket message", "error", err, "userID", c.userID)
		return false
	}
	c.outboundPending.Add(-1)
	c.shard.observer().OutboundMessage(len(message))
	return true
}

func (c *Connection) recoveryMetadata(component string) wsrecovery.Metadata {
	return wsrecovery.Metadata{
		Component: component,
		UserID:    c.userID,
		ClientIP:  c.clientIP,
		RequestID: c.requestID,
		ShardID:   c.shardID,
	}
}

// SendJSON marshals interface data to JSON and transmits it to the client.
// It returns true if scheduling was successful.
func (c *Connection) SendJSON(data interface{}) bool {
	message, err := json.Marshal(data)
	if err != nil {
		logger.ErrorAsync("Error marshalling JSON", "error", err, "userID", c.userID)
		return false
	}
	return c.Send(message)
}

// Send schedules a raw byte slice message for delivery. Returns false if closed or send buffer is full.
func (c *Connection) Send(message []byte) bool {
	return c.Enqueue(message) == nil
}

// Enqueue copies message and reports whether the outbound queue accepted it.
func (c *Connection) Enqueue(message []byte) error {
	return c.enqueueShared(bytes.Clone(message))
}

func (c *Connection) sendShared(message []byte) bool { return c.enqueueShared(message) == nil }

func (c *Connection) enqueueShared(message []byte) error {
	c.lifecycleMu.RLock()
	if c.draining.Load() {
		c.lifecycleMu.RUnlock()
		return ErrConnectionClosed
	}
	select {
	case <-c.ctx.Done():
		c.lifecycleMu.RUnlock()
		return ErrConnectionClosed
	default:
	}
	c.outboundPending.Add(1)
	select {
	case c.send <- message:
		c.consecutiveDrops.Store(0)
		c.lifecycleMu.RUnlock()
		return nil
	default:
		c.outboundPending.Add(-1)
		c.lifecycleMu.RUnlock()
		closeSlow := c.consecutiveDrops.Add(1) >= c.config.SlowConsumerDropThreshold
		c.shard.observer().OutboundDropped(closeSlow)
		if closeSlow {
			// Mark closed immediately, but never perform network Close from an
			// enqueue callback. At most one closer goroutine exists per session.
			c.requestClose(websocket.CloseTryAgainLater, "Outbound queue full")
		}
		return ErrSendQueueFull
	}
}

// GetUserID returns the User ID associated with this Connection session.
func (c *Connection) GetUserID() string {
	return c.userID
}

// GetShardID returns the Shard ID associated with this Connection session.
func (c *Connection) GetShardID() string {
	return c.shardID
}

// GetClientIP returns the remote client IP address.
func (c *Connection) GetClientIP() string {
	return c.clientIP
}

// GetShard returns the Shard manager this Connection is registered to.
func (c *Connection) GetShard() *Shard {
	return c.shard
}

// GetRequestID returns the trace request ID associated with the upgrading request.
func (c *Connection) GetRequestID() string {
	return c.requestID
}

func (c *Connection) routingLocation() routing.Location {
	if c.location != nil {
		return *c.location
	}
	return routing.Location{}
}
