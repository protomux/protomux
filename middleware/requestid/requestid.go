package requestid

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/protomux/protomux"
)

// Config for request id middleware.
type Config struct {
	Key   string // Local storage key; default "request_id"
	Bytes int    // number of random bytes (default 8 -> 16 hex chars)
}

// New assigns a random hex request id to each dispatch if not already present.
func New(cfg ...Config) protomux.Middleware {
	c := Config{Key: "request_id", Bytes: 8}
	if len(cfg) > 0 {
		if cfg[0].Key != "" {
			c.Key = cfg[0].Key
		}
		if cfg[0].Bytes > 0 {
			c.Bytes = cfg[0].Bytes
		}
	}
	return func(ctx *protomux.Ctx) error {
		if _, ok := ctx.Local(c.Key); !ok {
			b := make([]byte, c.Bytes)
			if _, err := rand.Read(b); err == nil {
				ctx.SetLocal(c.Key, hex.EncodeToString(b))
			}
		}
		return ctx.Next()
	}
}
