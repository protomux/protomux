package protomux

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
)

type connection struct {
	app    *App
	ws     *websocket.Conn
	closed atomic.Bool
	// rate limit state
	tokens     float64
	lastRefill time.Time
	baseCtx    context.Context     // carries auth claims
	topics     map[string]struct{} // subscribed topics
	onClose    []func()
}

func newConn(app *App, ws *websocket.Conn) *connection {
	return &connection{app: app, ws: ws}
}

func (c *connection) readLoop(ctx context.Context) {
	if c.app.cfg.Debug {
		log.Printf("protomux: readLoop start %p", c)
	}
	defer func() { // cleanup subscriptions
		c.app.removeConnection(c)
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
			if c.app.cfg.Debug {
				log.Printf("protomux: reader error: %v", err)
			}
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				if c.app.cfg.Debug {
					log.Printf("protomux: normal close frame received - exiting readLoop")
				}
				c.ws.Close(websocket.StatusNormalClosure, "closing")
				return
			}
			if c.app.cfg.Debug {
				log.Printf("protomux: abnormal termination - exiting readLoop")
			}
			c.ws.Close(websocket.StatusNormalClosure, "closing")
			return
		}
		br := bufio.NewReader(r)
		frame, err := decodeEnvelope(br, c.app.cfg.MaxMessageBytes)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				if c.app.cfg.Debug {
					log.Printf("protomux: decode error: %v", err)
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
			log.Printf("protomux: drain error: %v", derr)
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
	c.app.mu.RLock()
	h, ok := c.app.handlers[env.TypeName]
	c.app.mu.RUnlock()
	if !ok {
		// TODO: unknown type error reply
		return
	}
	ctx := &Ctx{conn: c, correlationID: env.CorrelationID, typeName: env.TypeName, baseCtx: c.baseCtx}
	var chain func(i int) error
	chain = func(i int) error {
		if i < len(c.app.middleware) {
			return c.app.middleware[i](ctx.withNext(func() error { return chain(i + 1) }))
		}
		// Terminal dispatch
		if h.protoFn != nil {
			// protobuf path
			// create new request instance
			reqVal := reflect.New(h.inProtoType.Elem()).Interface().(proto.Message)
			if err := proto.Unmarshal(env.Payload, reqVal); err != nil {
				if env.CorrelationID != 0 {
					_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: "error", Payload: encodeError(CodeInvalidArgument, "unmarshal failed")})
				}
				return err
			}
			respMsg, err := h.protoFn(ctx, reqVal)
			if err != nil {
				if env.CorrelationID != 0 {
					_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: "error", Payload: encodeError(CodeInternal, err.Error())})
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
				_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: "error", Payload: encodeError(CodeInternal, err.Error())})
			}
			return err
		}
		if env.CorrelationID != 0 && h.outTypeName != "" && resp != nil {
			if b, ok := resp.([]byte); ok {
				_ = c.writeEnvelope(&Envelope{Version: Version, CorrelationID: env.CorrelationID, TypeName: h.outTypeName, Payload: b})
			} else {
				// non-byte response unsupported in raw mode yet
				_ = c.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: env.CorrelationID, TypeName: "error", Payload: encodeError(CodeInternal, "raw handler must return []byte")})
			}
		}
		return nil
	}
	_ = chain(0)
}

func (c *connection) writeEnvelope(e *Envelope) error {
	ctx := context.Background()
	w, err := c.ws.Writer(ctx, websocket.MessageBinary)
	if err != nil {
		return err
	}
	if err := encodeEnvelope(w, e); err != nil {
		return err
	}
	if c.app.cfg.Debug {
		log.Printf("protomux: wrote envelope cid=%d type=%s", e.CorrelationID, e.TypeName)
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
