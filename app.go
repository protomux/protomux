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
	cfg          Config
	mu           sync.RWMutex
	handlers     map[string]handlerEntry // key: full protobuf request type name
	middleware   []Middleware
	jwtValidator JWTValidator
}

// Config holds server configuration.
type Config struct {
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	HeartbeatInterval time.Duration
	MaxMessageBytes   int
	RateLimitPerSec   int    // per-connection messages per second, 0=unlimited
	JWTSecret         []byte // symmetric HS* secret (MVP)
	Debug             bool   // enable verbose logging
}

func DefaultConfig() Config {
	return Config{
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		HeartbeatInterval: 30 * time.Second,
		MaxMessageBytes:   1 << 20, // 1 MiB
		RateLimitPerSec:   0,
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
		if len(cfg.JWTSecret) != 0 {
			c.JWTSecret = cfg.JWTSecret
		}
		c.Debug = cfg.Debug
	}
	app := &App{cfg: c, handlers: make(map[string]handlerEntry)}
	if len(c.JWTSecret) > 0 {
		app.jwtValidator = &HSJWTValidator{secret: c.JWTSecret}
	}
	return app
}

// Middleware function signature similar to Fiber.
type Middleware func(*Ctx) error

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

// ServeHTTP upgrades and manages a websocket connection.
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.jwtValidator != nil {
		if err := a.jwtValidator.ValidateRequest(r); err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	cws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"protomux.v1"}, OriginPatterns: []string{"localhost:5173", "http://localhost:5173"}})
	if err != nil {
		if a.cfg.Debug {
			println("protomux: websocket accept error:", err.Error())
		}
		return
	}
	conn := newConn(a, cws)
	if a.cfg.Debug {
		println("protomux: connection accepted")
	}
	// Use a background context so the connection isn't tied to the HTTP request context
	// which is canceled once ServeHTTP returns after the upgrade.
	go conn.readLoop(context.Background())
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
