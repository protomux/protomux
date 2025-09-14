package protomux

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"sync"
	"time"

	"github.com/coder/websocket"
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
)

// Code represents an application or transport error code.
type Code uint32

// Basic error codes (subset of gRPC-like semantics)
const (
	CodeOK Code = iota
	CodeCanceled
	_ // 2 unused to align with gRPC mapping
	CodeInvalidArgument
	_ // 4
	CodeNotFound
	CodeAlreadyExists
	CodePermissionDenied
	CodeResourceExhausted
	CodeFailedPrecondition
	CodeAborted
	CodeOutOfRange
	_ // 12
	CodeInternal
	CodeUnavailable
	_ // 15
	CodeUnauthenticated
)

// App is the main server container.
type App struct {
	cfg        Config
	mu         sync.RWMutex
	handlers   map[string]handlerEntry // key: full protobuf request type name
	middleware []Middleware
	upgradeMW  []UpgradeMiddleware
	// (optional future): metrics, logger
	// subscriptions: topic -> set of connections
	subsMu sync.RWMutex
	subs   map[string]map[*connection]struct{}
	// simple presence map: topic -> users count
	presence map[string]map[string]int // topic -> user -> ref count
}

// Config holds server configuration.
type Config struct {
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	HeartbeatInterval time.Duration
	MaxMessageBytes   int
	RateLimitPerSec   int  // per-connection messages per second, 0=unlimited
	Debug             bool // enable verbose logging
	// HTTP server settings
	HTTPAddr       string   // default :3000 if empty
	AllowedOrigins []string // optional list passed to websocket Accept OriginPatterns
}

func DefaultConfig() Config {
	return Config{
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		HeartbeatInterval: 30 * time.Second,
		MaxMessageBytes:   1 << 20, // 1 MiB
		RateLimitPerSec:   0,
		HTTPAddr:          ":3000",
	}
}

// New creates a new App with default config merged with given options.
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
		if cfg.HTTPAddr != "" {
			c.HTTPAddr = cfg.HTTPAddr
		}
		if len(cfg.AllowedOrigins) > 0 {
			c.AllowedOrigins = append([]string{}, cfg.AllowedOrigins...)
		}
	}
	app := &App{cfg: c, handlers: make(map[string]handlerEntry), subs: make(map[string]map[*connection]struct{}), presence: make(map[string]map[string]int)}
	// register internal subscription handlers (raw mode)
	_ = app.Register(internalTypeSubscribe, internalTypeAck, func(ctx *Ctx, req any) (any, error) {
		topic := string(req.([]byte))
		if topic == "" {
			return []byte("missing topic"), errors.New("missing topic")
		}
		app.addSubscription(topic, ctx.conn)
		return []byte("ok"), nil
	})
	_ = app.Register(internalTypeUnsubscribe, internalTypeAck, func(ctx *Ctx, req any) (any, error) {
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

// Publish broadcasts a payload with provided typeName to all clients subscribed to topic.
// typeName is the envelope TypeName clients receive (can be the domain event name, e.g. chat.message).
// Returns number of attempted deliveries.
func (a *App) Publish(topic, typeName string, payload []byte) int {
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
}

type unaryHandler func(ctx *Ctx, req any) (any, error)
type protoUnaryHandler func(ctx *Ctx, req proto.Message) (proto.Message, error)

// Register adds a unary handler for a protobuf request type name.
// outType may be empty for fire-and-forget.
func (a *App) Register(inType, outType string, h unaryHandler) error {
	if inType == "" || h == nil {
		return errors.New("invalid registration")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.handlers[inType]; exists {
		return errors.New("handler already registered: " + inType)
	}
	a.handlers[inType] = handlerEntry{inTypeName: inType, outTypeName: outType, fn: h}
	return nil
}

// RegisterProto registers a protobuf aware handler. Pass prototype message instances (pointer values)
// for in and out so their concrete types can be reflected. out may be nil for fire-and-forget.
func (a *App) RegisterProto(in proto.Message, out proto.Message, h protoUnaryHandler) error {
	if in == nil || h == nil {
		return errors.New("invalid proto registration")
	}
	inName := string(proto.MessageName(in))
	if inName == "" {
		return errors.New("could not determine input message name")
	}
	var outName string
	if out != nil {
		outName = string(proto.MessageName(out))
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.handlers[inName]; exists {
		return errors.New("handler already registered: " + inName)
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
	return nil
}

// Use appends middleware to the chain.
func (a *App) Use(mw ...Middleware) { a.middleware = append(a.middleware, mw...) }

// UseUpgrade registers upgrade middleware executed in order before websocket.Accept.
func (a *App) UseUpgrade(mw ...UpgradeMiddleware) { a.upgradeMW = append(a.upgradeMW, mw...) }

// ServeHTTP upgrades and manages a websocket connection.

func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	baseCtx := context.Background()
	// Run upgrade middleware chain
	for _, mw := range a.upgradeMW {
		ctx, err := mw(r)
		if err != nil {
			if a.cfg.Debug {
				println("protomux: upgrade middleware rejected:", err.Error())
			}
			http.Error(w, "unauthorized: "+err.Error(), http.StatusUnauthorized)
			return
		}
		if ctx != nil {
			baseCtx = ctx
		}
	}
	origins := a.cfg.AllowedOrigins
	if len(origins) == 0 {
		origins = []string{"localhost:*"}
	}
	cws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"protomux.v1"}, OriginPatterns: origins})
	if err != nil {
		if a.cfg.Debug {
			println("protomux: websocket accept error:", err.Error())
		}
		return
	}
	conn := newConn(a, cws)
	conn.baseCtx = baseCtx
	if a.cfg.Debug {
		println("protomux: connection accepted")
	}
	// Use a background context so the connection isn't tied to the HTTP request context
	// which is canceled once ServeHTTP returns after the upgrade.
	go conn.readLoop(baseCtx)
	if a.cfg.HeartbeatInterval > 0 {
		go conn.startHeartbeat(a.cfg.HeartbeatInterval)
	}
}

// Run attaches to an http.Server mux path.
func (a *App) Run(addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/ws", a)
	srv := &http.Server{Addr: addr, Handler: mux, ReadTimeout: a.cfg.ReadTimeout, WriteTimeout: a.cfg.WriteTimeout, IdleTimeout: a.cfg.IdleTimeout}
	return srv.ListenAndServe()
}

// Shutdown placeholder (future: track connections).
func (a *App) Shutdown(ctx context.Context) error { return nil }
