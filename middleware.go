package protomux

import "time"

// Recovery, Logging placeholders.

func Recovery() Middleware {
	return func(c *Ctx) error {
		return c.Next()
	}
}

func Logging() Middleware {
	return func(c *Ctx) error { return c.Next() }
}

// RateLimit applies simple token bucket per connection based on App cfg.
func RateLimit() Middleware {
	return func(c *Ctx) error {
		rl := c.conn.app.cfg.RateLimitPerSec
		if rl <= 0 {
			return c.Next()
		}
		now := time.Now()
		if c.conn.lastRefill.IsZero() {
			c.conn.lastRefill = now
			c.conn.tokens = float64(rl)
		}
		// refill
		elapsed := now.Sub(c.conn.lastRefill).Seconds()
		if elapsed > 0 {
			c.conn.tokens += elapsed * float64(rl)
			if c.conn.tokens > float64(rl) {
				c.conn.tokens = float64(rl)
			}
			c.conn.lastRefill = now
		}
		if c.conn.tokens < 1 {
			// Drop silently for MVP or later send error
			return nil
		}
		c.conn.tokens -= 1
		return c.Next()
	}
}
