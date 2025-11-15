// Package protomux provides a lightweight WebSocket-based RPC framework with Protocol Buffers support.
// It enables bidirectional communication between clients and servers using a custom wire protocol,
// with features including request-response patterns, pub/sub messaging, middleware, JWT authentication,
// connection admission control, and graceful shutdown.
package protomux

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"
)

// Version of the wire protocol supported by this server.
const Version byte = 1

// Flags bitmask for envelope frames.
const (
	FlagCompressed  = 0x01
	FlagError       = 0x02
	FlagStreamOpen  = 0x04
	FlagStreamMsg   = 0x08
	FlagStreamClose = 0x10
	// FlagCancel marks a frame requesting cancellation of an in-flight request identified by CorrelationID.
	FlagCancel = 0x20
	// FlagDeadline marks that the request payload is prefixed with a varint deadline in milliseconds (relative timeout).
	FlagDeadline = 0x40
)

// Standard type name for error frames.
const ErrorTypeName = "error"

// Code represents an application or transport error code.
type Code uint32

// Error codes following gRPC semantics.
// These codes provide a standardized way to communicate errors between client and server.
// See: https://grpc.github.io/grpc/core/md_doc_statuscodes.html
const (
	// CodeOK indicates the operation completed successfully.
	CodeOK Code = iota
	// CodeCanceled indicates the operation was canceled (typically by the caller).
	CodeCanceled
	_ // 2 unused to align with gRPC mapping
	// CodeInvalidArgument indicates the client specified an invalid argument.
	// This is more specific than FailedPrecondition and should be used for
	// semantic errors in the request parameters.
	CodeInvalidArgument
	_ // 4
	// CodeNotFound indicates a requested resource was not found.
	CodeNotFound
	// CodeAlreadyExists indicates an attempt to create a resource that already exists.
	CodeAlreadyExists
	// CodePermissionDenied indicates the caller does not have permission to execute
	// the specified operation. Use Unauthenticated if the caller is not authenticated.
	CodePermissionDenied
	// CodeResourceExhausted indicates some resource has been exhausted (e.g., quota,
	// rate limit, disk space).
	CodeResourceExhausted
	// CodeFailedPrecondition indicates the operation was rejected because the system
	// is not in a required state (e.g., deleting a non-empty directory).
	CodeFailedPrecondition
	// CodeAborted indicates the operation was aborted, typically due to a concurrency
	// issue like a transaction conflict or failed atomic operation.
	CodeAborted
	// CodeOutOfRange indicates the operation was attempted past the valid range
	// (e.g., seeking past end of file).
	CodeOutOfRange
	_ // 12
	// CodeInternal indicates an internal server error. This means some invariant
	// expected by the underlying system has been broken.
	CodeInternal
	// CodeUnavailable indicates the service is currently unavailable. This is most
	// likely a transient condition that can be corrected by retrying.
	CodeUnavailable
	_ // 15
	// CodeUnauthenticated indicates the request does not have valid authentication
	// credentials for the operation.
	CodeUnauthenticated
)

// App is the main server container that manages WebSocket connections, message routing,
// middleware execution, pub/sub subscriptions, and graceful shutdown.
type App struct {
	cfg            Config
	mu             sync.RWMutex
	handlers       map[string]handlerEntry // key: full protobuf request type name
	middleware     []Middleware
	upgradeMW      []UpgradeMiddleware
	originPatterns []string // optional websocket.Accept origin patterns (derived from CORS allow list)
	// connection tracking & graceful shutdown
	connsMu    sync.RWMutex
	conns      map[*connection]struct{}
	shutting   bool  // set when Shutdown invoked to refuse new connections
	activeRPCs int64 // atomic counter of in-flight RPC handlers
	// connection admission control (thundering herd prevention)
	connSemaphore      chan struct{} // buffered channel for connection limiting (nil if unlimited)
	upgradeRateLimiter *rate.Limiter // rate limiter for websocket upgrades (nil if unlimited)
	// (optional future): metrics, logger
	// subscriptions: topic -> set of connections
	subsMu sync.RWMutex
	subs   map[string]map[*connection]struct{}
	// simple presence map: topic -> users count
	presence map[string]map[string]int // topic -> user -> ref count
}

// Config holds server configuration options.
type Config struct {
	// ReadTimeout sets the maximum duration for reading the entire request from a WebSocket connection.
	ReadTimeout time.Duration
	// WriteTimeout sets the maximum duration for writing a response to a WebSocket connection.
	WriteTimeout time.Duration
	// IdleTimeout sets the maximum duration a connection can remain idle before being closed.
	IdleTimeout time.Duration
	// HeartbeatInterval sets the interval for sending ping frames to keep connections alive.
	// Set to 0 to disable heartbeats.
	HeartbeatInterval time.Duration
	// MaxMessageBytes sets the maximum size in bytes for incoming messages.
	MaxMessageBytes int
	// RateLimitPerSec sets the per-connection message rate limit in messages per second.
	// Set to 0 for unlimited.
	RateLimitPerSec int
	// Debug enables verbose logging for debugging purposes.
	Debug bool
	// ShutdownGracePeriod sets the maximum time to wait for in-flight RPCs during Shutdown.
	// Set to 0 to wait indefinitely.
	ShutdownGracePeriod time.Duration
	// HTTPAddr specifies the HTTP server address to listen on (e.g., ":3000").
	// Defaults to ":3000" if empty.
	HTTPAddr string
	// Logger specifies the logger instance to use. Defaults to slog.Default() if nil.
	Logger *slog.Logger
	// MaxConnections limits the maximum number of concurrent WebSocket connections.
	// Set to 0 for unlimited.
	MaxConnections int
	// MaxUpgradesPerSec limits the rate of WebSocket upgrade attempts per second.
	// Set to 0 for unlimited.
	MaxUpgradesPerSec float64
}

// DefaultConfig returns a Config with sensible default values.
// Default settings include 30s read/write timeouts, 2min idle timeout,
// 30s heartbeat interval, 1MiB max message size, and 5s shutdown grace period.
func DefaultConfig() Config {
	return Config{
		ReadTimeout:         30 * time.Second,
		WriteTimeout:        30 * time.Second,
		IdleTimeout:         2 * time.Minute,
		HeartbeatInterval:   30 * time.Second,
		MaxMessageBytes:     1 << 20, // 1 MiB
		RateLimitPerSec:     0,
		ShutdownGracePeriod: 5 * time.Second,
		HTTPAddr:            ":3000",
		Logger:              slog.Default(),
		MaxConnections:      0, // 0 = unlimited
		MaxUpgradesPerSec:   0, // 0 = unlimited
	}
}

// New creates a new App instance with the specified configuration.
// If cfg is nil or has zero values for certain fields, defaults from DefaultConfig() are used.
// The returned App is ready to have handlers registered and can be started with ListenAndServe.
func New(cfg *Config) *App {
	c := DefaultConfig()
	if cfg != nil {
		if cfg.ReadTimeout != 0 {
			c.ReadTimeout = cfg.ReadTimeout
		}
		if cfg.WriteTimeout != 0 {
			c.WriteTimeout = cfg.WriteTimeout
		}
		if cfg.IdleTimeout != 0 {
			c.IdleTimeout = cfg.IdleTimeout
		}
		if cfg.HeartbeatInterval != 0 {
			c.HeartbeatInterval = cfg.HeartbeatInterval
		}
		if cfg.MaxMessageBytes != 0 {
			c.MaxMessageBytes = cfg.MaxMessageBytes
		}
		if cfg.RateLimitPerSec != 0 {
			c.RateLimitPerSec = cfg.RateLimitPerSec
		}
		c.Debug = cfg.Debug
		if cfg.ShutdownGracePeriod != 0 {
			c.ShutdownGracePeriod = cfg.ShutdownGracePeriod
		}
		if cfg.HTTPAddr != "" {
			c.HTTPAddr = cfg.HTTPAddr
		}
		if cfg.Logger != nil {
			c.Logger = cfg.Logger
		}
		if cfg.MaxConnections != 0 {
			c.MaxConnections = cfg.MaxConnections
		}
		if cfg.MaxUpgradesPerSec != 0 {
			c.MaxUpgradesPerSec = cfg.MaxUpgradesPerSec
		}
	}
	app := &App{cfg: c, handlers: make(map[string]handlerEntry), subs: make(map[string]map[*connection]struct{}), presence: make(map[string]map[string]int), conns: make(map[*connection]struct{})}

	// Initialize connection admission control
	if c.MaxConnections > 0 {
		app.connSemaphore = make(chan struct{}, c.MaxConnections)
	}
	if c.MaxUpgradesPerSec > 0 {
		// Create rate limiter with burst capacity equal to 10% of rate or at least 1
		burst := int(c.MaxUpgradesPerSec * 0.1)
		if burst < 1 {
			burst = 1
		}
		app.upgradeRateLimiter = rate.NewLimiter(rate.Limit(c.MaxUpgradesPerSec), burst)
	}

	// register internal subscription handlers (raw mode)
	app.Register(internalTypeSubscribe, internalTypeAck, func(ctx *Ctx, req any) (any, error) {
		topic := string(req.([]byte))
		if topic == "" {
			return []byte("missing topic"), errors.New("missing topic")
		}
		app.addSubscription(topic, ctx.conn)
		return []byte("ok"), nil
	})
	app.Register(internalTypeUnsubscribe, internalTypeAck, func(ctx *Ctx, req any) (any, error) {
		topic := string(req.([]byte))
		if topic == "" {
			return []byte("missing topic"), errors.New("missing topic")
		}
		app.removeSubscription(topic, ctx.conn)
		return []byte("ok"), nil
	})
	return app
}

// internal type names (raw handlers) for subscription system
const (
	internalTypeSubscribe   = "protomux.subscribe"
	internalTypeUnsubscribe = "protomux.unsubscribe"
	internalTypeAck         = "protomux.ack"
	internalTypeDrain       = "protomux.drain" // server->client notification of graceful shutdown (cid=0)
)

// addSubscription registers a connection to a topic.
func (a *App) addSubscription(topic string, c *connection) {
	a.subsMu.Lock()
	defer a.subsMu.Unlock()
	set, ok := a.subs[topic]
	if !ok {
		set = make(map[*connection]struct{})
		a.subs[topic] = set
	}
	set[c] = struct{}{}
	if c.topics == nil {
		c.topics = make(map[string]struct{})
	}
	c.topics[topic] = struct{}{}
}

// removeSubscription removes a connection from a topic set.
func (a *App) removeSubscription(topic string, c *connection) {
	a.subsMu.Lock()
	defer a.subsMu.Unlock()
	if set, ok := a.subs[topic]; ok {
		delete(set, c)
		if len(set) == 0 {
			delete(a.subs, topic)
		}
	}
	if c.topics != nil {
		delete(c.topics, topic)
	}
}

// removeConnection cleans all subscriptions for a closing connection.
func (a *App) removeConnection(c *connection) {
	a.subsMu.Lock()
	defer a.subsMu.Unlock()
	for t := range c.topics {
		if set, ok := a.subs[t]; ok {
			delete(set, c)
			if len(set) == 0 {
				delete(a.subs, t)
			}
		}
	}
}

// Publish broadcasts a proto message with provided typeName to all clients subscribed to topic.
// typeName is the envelope TypeName clients receive (can be the domain event name, e.g. chat.message).
// Returns number of attempted deliveries.
func (a *App) Publish(topic, typeName string, protoEvent proto.Message) int {
	payload, err := proto.Marshal(protoEvent)
	if err != nil {
		return 0
	}
	a.subsMu.RLock()
	set, ok := a.subs[topic]
	if !ok || len(set) == 0 {
		a.subsMu.RUnlock()
		return 0
	}
	conns := make([]*connection, 0, len(set))
	for c := range set {
		conns = append(conns, c)
	}
	a.subsMu.RUnlock()
	count := 0
	for _, c := range conns {
		if err := c.writeEnvelope(&Envelope{Version: Version, CorrelationID: 0, TypeName: typeName, Payload: payload}); err == nil {
			count++
		}
	}
	return count
}

// Middleware function signature similar to Fiber.
type Middleware func(*Ctx) error

// UpgradeMiddleware runs during HTTP->WebSocket upgrade. It can inspect the *http.Request.
// It returns a (possibly wrapped) context to attach to the connection or an error to abort.
// If it returns (nil, nil) the original context is used. If error is non-nil the upgrade is rejected.
type UpgradeMiddleware func(r *http.Request) (context.Context, error)

// handlerEntry includes the main handler and meta for pairing.
type handlerEntry struct {
	// string names used for envelope routing
	inTypeName  string
	outTypeName string
	// raw handler (legacy) working on any payload ([]byte)
	fn unaryHandler
	// protobuf enhanced handler
	protoFn      protoUnaryHandler
	inProtoType  reflect.Type // pointer type implementing proto.Message
	outProtoType reflect.Type
	authorizer   Authorizer // optional per-handler authorizer
}

type unaryHandler func(ctx *Ctx, req any) (any, error)
type protoUnaryHandler func(ctx *Ctx, req proto.Message) (proto.Message, error)

// Authorizer decides whether a request for the given envelope type is permitted.
// Returning nil means allowed; error means denied (will be sent as error frame).
type Authorizer func(ctx *Ctx) error

// WithAuthorizer sets a per-handler authorizer (builder style for future extensibility).
func (a *App) WithAuthorizer(inType string, auth Authorizer) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	h, ok := a.handlers[inType]
	if !ok {
		return errors.New("handler not found: " + inType)
	}
	h.authorizer = auth
	a.handlers[inType] = h
	return nil
}

// Register adds a unary handler for a protobuf request type name.
// outType may be empty for fire-and-forget.
// Panics if inType is empty, handler is nil, or handler already registered.
func (a *App) Register(inType, outType string, h unaryHandler) {
	if inType == "" || h == nil {
		panic("protomux: invalid registration - inType and handler must not be empty/nil")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.handlers[inType]; exists {
		panic("protomux: handler already registered: " + inType)
	}
	a.handlers[inType] = handlerEntry{inTypeName: inType, outTypeName: outType, fn: h}
}

// RegisterWithAuth registers a raw handler with an authorizer.
// Panics if registration fails (see Register).
func (a *App) RegisterWithAuth(inType, outType string, auth Authorizer, h unaryHandler) {
	a.Register(inType, outType, h)
	if auth != nil {
		if err := a.WithAuthorizer(inType, auth); err != nil {
			panic("protomux: " + err.Error())
		}
	}
}

// RegisterProto registers a protobuf aware handler. Pass prototype message instances (pointer values)
// for in and out so their concrete types can be reflected. out may be nil for fire-and-forget.
// Panics if in is nil, handler is nil, message name cannot be determined, or handler already registered.
func (a *App) RegisterProto(in proto.Message, out proto.Message, h protoUnaryHandler) {
	if in == nil || h == nil {
		panic("protomux: invalid proto registration - in message and handler must not be nil")
	}
	inName := string(proto.MessageName(in))
	if inName == "" {
		panic("protomux: could not determine input message name")
	}
	var outName string
	if out != nil {
		outName = string(proto.MessageName(out))
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.handlers[inName]; exists {
		panic("protomux: handler already registered: " + inName)
	}
	a.handlers[inName] = handlerEntry{
		inTypeName:  inName,
		outTypeName: outName,
		protoFn:     h,
		inProtoType: reflect.TypeOf(in),
		outProtoType: func() reflect.Type {
			if out != nil {
				return reflect.TypeOf(out)
			}
			return nil
		}(),
	}
}

// RegisterProtoWithAuth registers a protobuf handler with an authorizer.
// Panics if registration fails (see RegisterProto).
func (a *App) RegisterProtoWithAuth(in proto.Message, out proto.Message, auth Authorizer, h protoUnaryHandler) {
	a.RegisterProto(in, out, h)
	inName := string(proto.MessageName(in))
	if auth != nil {
		if err := a.WithAuthorizer(inName, auth); err != nil {
			panic("protomux: " + err.Error())
		}
	}
}

// Use appends middleware functions to the middleware chain.
// Middleware is executed in the order registered for each incoming request,
// allowing request/response interception, logging, authentication, etc.
func (a *App) Use(mw ...Middleware) { a.middleware = append(a.middleware, mw...) }

// UseUpgrade registers upgrade middleware executed in order before websocket.Accept.
// These middleware functions can inspect the HTTP request and return a context or error
// to accept/reject the WebSocket upgrade.
func (a *App) UseUpgrade(mw ...UpgradeMiddleware) { a.upgradeMW = append(a.upgradeMW, mw...) }

// SetOriginPatterns sets the origin patterns used at the websocket.Accept layer.
// This should typically mirror the list passed to the CORS upgrade middleware so both
// the early HTTP check and the websocket library enforce the same policy. Patterns
// follow coder/websocket semantics (exact origins or patterns like "http://localhost:*" or "*").
func (a *App) SetOriginPatterns(pats []string) { a.originPatterns = append([]string(nil), pats...) }

// ServeHTTP implements http.Handler to upgrade HTTP connections to WebSocket.
// It handles upgrade middleware execution, connection admission control (rate limiting
// and max connections), and delegates to the WebSocket connection handler.
// Returns HTTP errors if the upgrade is rejected or server is shutting down.
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// refuse new connections if shutting down
	a.connsMu.RLock()
	shutting := a.shutting
	a.connsMu.RUnlock()
	if shutting {
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}

	// Connection admission control: rate limit websocket upgrades (thundering herd prevention)
	if a.upgradeRateLimiter != nil {
		if !a.upgradeRateLimiter.Allow() {
			if a.cfg.Debug {
				a.cfg.Logger.Debug("upgrade rate limit exceeded")
			}
			w.Header().Set("Retry-After", "5")
			http.Error(w, "too many connection attempts, retry later", http.StatusTooManyRequests)
			return
		}
	}

	// Connection admission control: enforce max concurrent connections
	var semaphoreAcquired bool
	if a.connSemaphore != nil {
		select {
		case a.connSemaphore <- struct{}{}:
			semaphoreAcquired = true
			// Will be released when connection closes
		default:
			if a.cfg.Debug {
				a.cfg.Logger.Debug("connection limit reached", "max", a.cfg.MaxConnections)
			}
			w.Header().Set("Retry-After", "10")
			http.Error(w, "connection limit reached, retry later", http.StatusServiceUnavailable)
			return
		}
	}

	baseCtx := context.Background()
	// Run upgrade middleware chain
	for _, mw := range a.upgradeMW {
		ctx, err := mw(r)
		if err != nil {
			if a.cfg.Debug {
				a.cfg.Logger.Debug("upgrade middleware rejected", "error", err)
			}
			// Release semaphore if acquired before returning error
			if semaphoreAcquired {
				<-a.connSemaphore
			}
			http.Error(w, "unauthorized: "+err.Error(), http.StatusUnauthorized)
			return
		}
		if ctx != nil {
			baseCtx = ctx
		}
	}
	// Permit cross-origin websocket upgrades (different dev ports) by supplying origin patterns.
	// coder/websocket enforces same-origin by default; OriginPatterns lifts that restriction while
	// still letting us constrain acceptable origins via SetOriginPatterns.
	acceptPatterns := a.originPatterns
	cws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"protomux.v1"}, OriginPatterns: acceptPatterns})
	if err != nil {
		if a.cfg.Debug {
			a.cfg.Logger.Debug("websocket accept error", "error", err)
		}
		// Release semaphore if acquired before returning error
		if semaphoreAcquired {
			<-a.connSemaphore
		}
		return
	}
	conn := newConn(a, cws)
	conn.baseCtx = baseCtx

	// Register cleanup callback to release semaphore when connection closes
	if semaphoreAcquired {
		conn.addOnClose(func() {
			<-a.connSemaphore
		})
	}

	// register connection
	a.connsMu.Lock()
	if a.shutting { // double-check after lock
		a.connsMu.Unlock()
		cws.Close(websocket.StatusPolicyViolation, "shutting down")
		return
	}
	a.conns[conn] = struct{}{}
	a.connsMu.Unlock()
	if a.cfg.Debug {
		a.cfg.Logger.Debug("connection accepted")
	}
	// Use a background context so the connection isn't tied to the HTTP request context
	// which is canceled once ServeHTTP returns after the upgrade.
	go conn.readLoop(baseCtx)
	if a.cfg.HeartbeatInterval > 0 {
		go conn.startHeartbeat(a.cfg.HeartbeatInterval)
	}
}

// Run attaches to an http.Server mux path.

// Shutdown initiates graceful shutdown: stops accepting new connections, sends a drain
// notification to all clients, waits for active RPCs (requests with correlation IDs) to finish
// or until context cancellation, then closes all websocket connections.
func (a *App) Shutdown(ctx context.Context) error {
	a.connsMu.Lock()
	if a.shutting {
		a.connsMu.Unlock()
		return nil
	}
	a.shutting = true
	// snapshot current connections
	conns := make([]*connection, 0, len(a.conns))
	for c := range a.conns {
		conns = append(conns, c)
	}
	a.connsMu.Unlock()
	// send drain notice (best effort)
	for _, c := range conns {
		_ = c.writeEnvelope(&Envelope{Version: Version, CorrelationID: 0, TypeName: internalTypeDrain, Payload: []byte("draining")})
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var graceTimer <-chan time.Time
	if a.cfg.ShutdownGracePeriod > 0 {
		grace := time.NewTimer(a.cfg.ShutdownGracePeriod)
		defer grace.Stop()
		graceTimer = grace.C
	}
waitLoop:
	for {
		if ctx.Err() != nil {
			break
		}
		if atomic.LoadInt64(&a.activeRPCs) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-graceTimer:
			if a.cfg.Debug {
				a.cfg.Logger.Debug("shutdown grace period expired")
			}
			break waitLoop
		case <-ticker.C:
			continue
		}
	}
	// close all connections
	a.connsMu.Lock()
	for c := range a.conns {
		c.ws.Close(websocket.StatusNormalClosure, "shutdown")
		delete(a.conns, c)
	}
	a.connsMu.Unlock()
	return ctx.Err()
}
