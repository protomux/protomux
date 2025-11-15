package recovery

import (
	"runtime/debug"

	"github.com/protomux/protomux"
)

// New provides panic recovery for request handling.
func New() protomux.Middleware {
	return func(c *protomux.Ctx) error {
		defer func() {
			if r := recover(); r != nil {
				c.Logger().Error("panic recovered", "cid", c.CorrelationID(), "type", c.TypeName(), "panic", r)
				if c.Debug() {
					debug.PrintStack()
				}
				c.ReplyError(protomux.CodeInternal, "internal server error")
			}
		}()
		return c.Next()
	}
}
