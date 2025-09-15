package recovery

import (
	"log"
	"runtime/debug"

	"github.com/protomux/protomux"
)

// New provides panic recovery for request handling.
func New() protomux.Middleware {
	return func(c *protomux.Ctx) error {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("protomux: panic recovered cid=%d type=%s panic=%v", c.CorrelationID(), c.TypeName(), r)
				if c.Debug() {
					debug.PrintStack()
				}
				c.ReplyError(protomux.CodeInternal, "internal server error")
			}
		}()
		return c.Next()
	}
}
