package protomux

// Ctx is passed to middleware and handlers.
type Ctx struct {
	conn          *connection
	correlationID uint64
	typeName      string
	next          func() error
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

// Push sends an unsolicited server->client message (correlation id 0).
func (c *Ctx) Push(typeName string, payload []byte) error {
	return c.conn.writeEnvelope(&Envelope{Version: Version, CorrelationID: 0, TypeName: typeName, Payload: payload})
}

// Connection returns underlying internal connection (subject to change API).
func (c *Ctx) Connection() *connection { return c.conn }
