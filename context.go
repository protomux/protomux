package protomux

import (
	"context"
	"log/slog"
)

// Ctx is the request context passed to middleware and handlers.
// It provides access to request metadata, connection information, local storage,
// and helper methods for sending responses and errors.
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

// Logger returns the configured slog.Logger instance.
func (c *Ctx) Logger() *slog.Logger {
	if c.conn != nil && c.conn.app.cfg.Logger != nil {
		return c.conn.app.cfg.Logger
	}
	return slog.Default()
}

// ReplyError sends an error envelope if the current request has a correlation id.
func (c *Ctx) ReplyError(code Code, msg string, details ...ErrorDetail) {
	if c.conn == nil || c.correlationID == 0 {
		return
	}
	_ = c.conn.writeEnvelope(&Envelope{Version: Version, Flags: FlagError, CorrelationID: c.correlationID, TypeName: ErrorTypeName, Payload: encodeError(code, msg, details...)})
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

// Push sends an unsolicited server-to-client message with correlation ID 0.
// This is useful for server-initiated notifications or events that are not in response
// to a client request.
func (c *Ctx) Push(typeName string, payload []byte) error {
	return c.conn.writeEnvelope(&Envelope{Version: Version, CorrelationID: 0, TypeName: typeName, Payload: payload})
}

// Connection returns the underlying internal connection.
// Note: This API is subject to change and should be used with caution.
func (c *Ctx) Connection() *connection { return c.conn }

// OnClose registers a callback that will run when the underlying websocket connection closes.
// Callbacks should be fast and must not block; they run in the reader goroutine defer.
func (c *Ctx) OnClose(fn func()) {
	if c.conn != nil {
		c.conn.addOnClose(fn)
	}
}

// BaseContext returns the context passed during the WebSocket upgrade.
// This context may contain authentication claims or other upgrade-time metadata.
func (c *Ctx) BaseContext() context.Context { return c.baseCtx }

// Helper methods for common error responses

// NotFound sends a CodeNotFound error response.
func (c *Ctx) NotFound(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeNotFound, msg, details...)
}

// Forbidden sends a CodePermissionDenied error response.
func (c *Ctx) Forbidden(msg string, details ...ErrorDetail) {
	c.ReplyError(CodePermissionDenied, msg, details...)
}

// InvalidArgument sends a CodeInvalidArgument error response.
func (c *Ctx) InvalidArgument(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeInvalidArgument, msg, details...)
}

// Unauthenticated sends a CodeUnauthenticated error response.
func (c *Ctx) Unauthenticated(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeUnauthenticated, msg, details...)
}

// PermissionDenied sends a CodePermissionDenied error response.
func (c *Ctx) PermissionDenied(msg string, details ...ErrorDetail) {
	c.ReplyError(CodePermissionDenied, msg, details...)
}

// Internal sends a CodeInternal error response.
func (c *Ctx) Internal(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeInternal, msg, details...)
}

// Unavailable sends a CodeUnavailable error response.
func (c *Ctx) Unavailable(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeUnavailable, msg, details...)
}

// Canceled sends a CodeCanceled error response.
func (c *Ctx) Canceled(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeCanceled, msg, details...)
}

// AlreadyExists sends a CodeAlreadyExists error response.
func (c *Ctx) AlreadyExists(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeAlreadyExists, msg, details...)
}

// ResourceExhausted sends a CodeResourceExhausted error response.
func (c *Ctx) ResourceExhausted(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeResourceExhausted, msg, details...)
}

// FailedPrecondition sends a CodeFailedPrecondition error response.
func (c *Ctx) FailedPrecondition(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeFailedPrecondition, msg, details...)
}

// Aborted sends a CodeAborted error response.
func (c *Ctx) Aborted(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeAborted, msg, details...)
}

// OutOfRange sends a CodeOutOfRange error response.
func (c *Ctx) OutOfRange(msg string, details ...ErrorDetail) {
	c.ReplyError(CodeOutOfRange, msg, details...)
}
