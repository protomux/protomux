package protomux

import (
	"context"
)

// Ctx is passed to middleware and handlers.
type Ctx struct {
	conn          *connection
	correlationID uint64
	typeName      string
	next          func() error
	baseCtx       context.Context
	locals        map[string]any // middleware/handler scoped storage
}

func (c *Ctx) withNext(n func() error) *Ctx { c.next = n; return c }

// Next advances the middleware chain.
func (c *Ctx) Next() error {
	if c.next != nil {
		return c.next()
	}
	return nil
}

// CorrelationID returns envelope correlation id.
func (c *Ctx) CorrelationID() uint64 { return c.correlationID }

// TypeName returns the inbound request type name.
func (c *Ctx) TypeName() string { return c.typeName }

// Debug returns whether the application is in debug mode.
func (c *Ctx) Debug() bool { return c.conn != nil && c.conn.app.cfg.Debug }

// ReplyError sends an error envelope if the current request has a correlation id.
func (c *Ctx) ReplyError(code Code, msg string) {
	if c.conn == nil || c.correlationID == 0 {
		return
	}
	_ = c.conn.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: c.correlationID, TypeName: "error", Payload: encodeError(code, msg)})
}

// Local returns a stored value and presence flag.
func (c *Ctx) Local(key string) (any, bool) {
	if c.locals == nil {
		return nil, false
	}
	v, ok := c.locals[key]
	return v, ok
}

// SetLocal sets a local value.
func (c *Ctx) SetLocal(key string, v any) {
	if c.locals == nil {
		c.locals = make(map[string]any)
	}
	c.locals[key] = v
}

// Push sends an unsolicited server->client message (correlation id 0).
func (c *Ctx) Push(typeName string, payload []byte) error {
	return c.conn.writeEnvelope(&Envelope{Version: Version, CorrelationID: 0, TypeName: typeName, Payload: payload})
}

// Connection returns underlying internal connection (subject to change API).
func (c *Ctx) Connection() *connection { return c.conn }

// OnClose registers a callback that will run when the underlying websocket connection closes.
// Callbacks should be fast and must not block; they run in the reader goroutine defer.
func (c *Ctx) OnClose(fn func()) {
	if c.conn != nil {
		c.conn.addOnClose(fn)
	}
}

// BaseContext exposes the underlying context passed during upgrade (may hold auth claims).
func (c *Ctx) BaseContext() context.Context { return c.baseCtx }
