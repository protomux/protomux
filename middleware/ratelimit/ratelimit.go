package ratelimit

import (
	"sync"
	"time"

	"github.com/protomux/protomux"
)

type bucket struct {
	tokens float64
	last   time.Time
}

// Config for rate limiter.
type Config struct {
	Rate  float64 // tokens per second
	Burst float64 // max capacity
	Drop  bool    // if true silently drop; else pass error via ReplyError
}

// New returns a token bucket rate limiting middleware.
func New(cfg Config) protomux.Middleware {
	if cfg.Rate <= 0 {
		cfg.Rate = 0
	}
	if cfg.Burst <= 0 {
		cfg.Burst = cfg.Rate
	}
	var (
		mu      sync.Mutex
		buckets = make(map[*protomux.Ctx]*bucket)
	)
	return func(ctx *protomux.Ctx) error {
		if cfg.Rate <= 0 {
			return ctx.Next()
		}
		mu.Lock()
		b := buckets[ctx]
		if b == nil {
			b = &bucket{tokens: cfg.Burst, last: time.Now()}
			buckets[ctx] = b
		}
		now := time.Now()
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * cfg.Rate
			if b.tokens > cfg.Burst {
				b.tokens = cfg.Burst
			}
			b.last = now
		}
		if b.tokens < 1 {
			mu.Unlock()
			if cfg.Drop {
				return nil
			}
			ctx.ReplyError(protomux.CodeResourceExhausted, "rate limit")
			return nil
		}
		b.tokens -= 1
		mu.Unlock()
		return ctx.Next()
	}
}
