package logging

import (
	"log"
	"time"

	"github.com/protomux/protomux"
)

type Config struct {
	Logger       *log.Logger
	RequestIDKey string // local key to display (default "request_id")
}

// New logs request latency when Debug mode is enabled.
func New(cfg ...Config) protomux.Middleware {
	c := Config{RequestIDKey: "request_id"}
	if len(cfg) > 0 {
		if cfg[0].Logger != nil {
			c.Logger = cfg[0].Logger
		}
		if cfg[0].RequestIDKey != "" {
			c.RequestIDKey = cfg[0].RequestIDKey
		}
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
	return func(ctx *protomux.Ctx) error {
		start := time.Now()
		err := ctx.Next()
		if ctx.Debug() {
			rid, _ := ctx.Local(c.RequestIDKey)
			if err != nil {
				c.Logger.Printf("protomux: request cid=%d type=%s rid=%v err=%v duration=%s", ctx.CorrelationID(), ctx.TypeName(), rid, err, time.Since(start))
			} else {
				c.Logger.Printf("protomux: request cid=%d type=%s rid=%v duration=%s", ctx.CorrelationID(), ctx.TypeName(), rid, time.Since(start))
			}
		}
		return err
	}
}
