package protomux

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
)

type connection struct {
	app     *App
	ws      *websocket.Conn
	closed  atomic.Bool
	baseCtx context.Context     // carries auth claims
	topics  map[string]struct{} // subscribed topics
	onClose []func()
	// inFlight maps correlation id -> cancel func for deadline/cancellation support
	inFlight   map[uint64]context.CancelFunc
	inFlightMu sync.Mutex
	// writeMu serializes writes to the websocket to avoid frame interleaving/corruption.
	writeMu sync.Mutex
}

func newConn(app *App, ws *websocket.Conn) *connection {
	return &connection{app: app, ws: ws, inFlight: make(map[uint64]context.CancelFunc)}
}

func (c *connection) readLoop(ctx context.Context) {
	if c.app.cfg.Debug {
		c.app.cfg.Logger.Debug("readLoop start", "conn", c)
	}
	defer func() { // cleanup subscriptions
		c.app.removeConnection(c)
		// unregister from app connections
		c.app.connsMu.Lock()
		delete(c.app.conns, c)
		c.app.connsMu.Unlock()
		// run callbacks
		for _, f := range c.onClose {
			func() { defer func() { recover() }(); f() }()
		}
	}()
	for {
		if ctx.Err() != nil {
			return
		}
		_, r, err := c.ws.Reader(ctx)
		if err != nil {
			status := websocket.CloseStatus(err)
			// StatusNoStatusRcvd (-1) means client closed without a status code, which is normal
			if status == websocket.StatusNormalClosure || status == websocket.StatusNoStatusRcvd {
				if c.app.cfg.Debug {
					c.app.cfg.Logger.Debug("normal close frame received - exiting readLoop")
				}
				c.ws.Close(websocket.StatusNormalClosure, "closing")
				return
			}
			if c.app.cfg.Debug {
				c.app.cfg.Logger.Warn("abnormal termination - exiting readLoop", "error", err)
			}
			c.ws.Close(websocket.StatusAbnormalClosure, "closing")
			return
		}
		br := bufio.NewReader(r)
		frame, err := decodeEnvelope(br, c.app.cfg.MaxMessageBytes)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				if c.app.cfg.Debug {
					c.app.cfg.Logger.Warn("decode error", "error", err)
				}
			}
			// attempt to continue; if EOF we'll break
			if errors.Is(err, io.EOF) {
				c.ws.Close(websocket.StatusNormalClosure, "closing")
				return
			}
			continue
		}
		// Drain any unread bytes in this frame so next Reader() call succeeds.
		if _, derr := io.Copy(io.Discard, br); derr != nil && c.app.cfg.Debug {
			c.app.cfg.Logger.Warn("drain error", "error", derr)
		}
		c.dispatch(frame)
	}
}

// addOnClose registers a callback executed when the websocket connection closes.
func (c *connection) addOnClose(fn func()) {
	if fn == nil {
		return
	}
	c.onClose = append(c.onClose, fn)
}

func (c *connection) dispatch(env *Envelope) {
	// Handle cancellation frames early
	if env.Flags&FlagCancel != 0 && env.CorrelationID != 0 {
		c.inFlightMu.Lock()
		if cf, ok := c.inFlight[env.CorrelationID]; ok {
			delete(c.inFlight, env.CorrelationID)
			c.inFlightMu.Unlock()
			cf()
			if c.app.cfg.Debug {
				c.app.cfg.Logger.Debug("canceled", "cid", env.CorrelationID)
			}
		} else {
			c.inFlightMu.Unlock()
		}
		return
	}
	c.app.mu.RLock()
	h, ok := c.app.handlers[env.TypeName]
	c.app.mu.RUnlock()
	if !ok {
		if env.CorrelationID != 0 {
			_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodeNotFound, "unknown type")})
		}
		return
	}
	base := c.baseCtx
	var cancel context.CancelFunc
	if env.Flags&FlagDeadline != 0 { // payload starts with deadline ms varint then rest is actual payload
		// parse deadline
		dl, n := binary.Uvarint(env.Payload)
		if n > 0 {
			timeout := time.Duration(dl) * time.Millisecond
			base, cancel = context.WithTimeout(base, timeout)
			env.Payload = env.Payload[n:]
		}
	}
	ctx := &Ctx{conn: c, correlationID: env.CorrelationID, typeName: env.TypeName, baseCtx: base}
	if cancel != nil && env.CorrelationID != 0 { // track cancel func
		c.inFlightMu.Lock()
		c.inFlight[env.CorrelationID] = cancel
		c.inFlightMu.Unlock()
		defer func(cid uint64) {
			c.inFlightMu.Lock()
			delete(c.inFlight, cid)
			c.inFlightMu.Unlock()
			cancel()
		}(env.CorrelationID)
	}
	var chain func(i int) error
	chain = func(i int) error {
		if i < len(c.app.middleware) {
			return c.app.middleware[i](ctx.withNext(func() error { return chain(i + 1) }))
		}
		// Terminal dispatch
		// Per-handler authorization
		if h.authorizer != nil {
			if err := h.authorizer(ctx); err != nil {
				if env.CorrelationID != 0 {
					_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodePermissionDenied, err.Error())})
				}
				return err
			}
		}
		// increment active rpc counter if correlation id non-zero (request/response interaction)
		if env.CorrelationID != 0 {
			atomic.AddInt64(&c.app.activeRPCs, 1)
			defer atomic.AddInt64(&c.app.activeRPCs, -1)
		}
		if h.protoFn != nil {
			// protobuf path
			// create new request instance
			reqVal := reflect.New(h.inProtoType.Elem()).Interface().(proto.Message)
			if err := proto.Unmarshal(env.Payload, reqVal); err != nil {
				if env.CorrelationID != 0 {
					_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodeInvalidArgument, "unmarshal failed")})
				}
				return err
			}
			respMsg, err := h.protoFn(ctx, reqVal)
			if err != nil {
				if env.CorrelationID != 0 {
					_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodeInternal, err.Error())})
				}
				return err
			}
			if env.CorrelationID != 0 && respMsg != nil && h.outTypeName != "" {
				b, mErr := proto.Marshal(respMsg)
				if mErr != nil {
					return mErr
				}
				_ = c.writeEnvelope(&Envelope{Version: Version, CorrelationID: env.CorrelationID, TypeName: h.outTypeName, Payload: b})
			}
			return nil
		}
		// legacy raw path
		resp, err := h.fn(ctx, env.Payload)
		if err != nil {
			if env.CorrelationID != 0 {
				_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodeInternal, err.Error())})
			}
			return err
		}
		if env.CorrelationID != 0 && h.outTypeName != "" && resp != nil {
			if b, ok := resp.([]byte); ok {
				_ = c.writeEnvelope(&Envelope{Version: Version, CorrelationID: env.CorrelationID, TypeName: h.outTypeName, Payload: b})
			} else {
				// non-byte response unsupported in raw mode yet
				_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: ErrorTypeName, Payload: encodeError(CodeInternal, "raw handler must return []byte")})
			}
		}
		return nil
	}
	_ = chain(0)
}

func (c *connection) writeEnvelope(e *Envelope) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx := context.Background()
	w, err := c.ws.Writer(ctx, websocket.MessageBinary)
	if err != nil {
		return err
	}
	if err := encodeEnvelope(w, e); err != nil {
		return err
	}
	if c.app.cfg.Debug {
		c.app.cfg.Logger.Debug("wrote envelope", "cid", e.CorrelationID, "type", e.TypeName)
	}
	return w.Close()
}

// Heartbeat placeholder.
func (c *connection) startHeartbeat(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	missed := 0
	for range ticker.C {
		if c.closed.Load() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), interval/2)
		if err := c.ws.Ping(ctx); err != nil {
			missed++
			cancel()
			if missed >= 2 {
				c.ws.Close(websocket.StatusPolicyViolation, "missed pongs")
				return
			}
			continue
		}
		cancel()
		missed = 0
	}
}
