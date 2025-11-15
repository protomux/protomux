package logging

import (
	"context"
	"log/slog"
	"time"

	"github.com/protomux/protomux"
)

type Config struct {
	RequestIDKey string     // local key to display (default "request_id")
	Level        slog.Level // log level (default Info)
}

// New logs request latency and details at the configured level.
// By default logs at Info level. Use slog.LevelDebug for verbose logging.
func New(cfg ...Config) protomux.Middleware {
	c := Config{RequestIDKey: "request_id", Level: slog.LevelInfo}
	if len(cfg) > 0 {
		if cfg[0].RequestIDKey != "" {
			c.RequestIDKey = cfg[0].RequestIDKey
		}
		c.Level = cfg[0].Level
	}
	return func(ctx *protomux.Ctx) error {
		start := time.Now()
		err := ctx.Next()
		duration := time.Since(start)

		logger := ctx.Logger()
		rid, _ := ctx.Local(c.RequestIDKey)

		if err != nil {
			logger.Log(context.Background(), c.Level, "request error",
				"cid", ctx.CorrelationID(),
				"type", ctx.TypeName(),
				"rid", rid,
				"error", err,
				"duration", duration,
			)
		} else {
			logger.Log(context.Background(), c.Level, "request completed",
				"cid", ctx.CorrelationID(),
				"type", ctx.TypeName(),
				"rid", rid,
				"duration", duration,
			)
		}
		return err
	}
}
