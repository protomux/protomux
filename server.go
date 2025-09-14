package protomux

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

// ListenAndServe starts the HTTP/WebSocket server and blocks until context cancellation
// or a fatal listen error. This replaces the older combined HTTP+gRPC version.
func (a *App) ListenAndServe(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	errCh := make(chan error, 1)
	httpSrv := &http.Server{Addr: a.cfg.HTTPAddr, Handler: a, ReadTimeout: a.cfg.ReadTimeout, WriteTimeout: a.cfg.WriteTimeout, IdleTimeout: a.cfg.IdleTimeout}
	go func() {
		if a.cfg.Debug {
			slog.Info("protomux listening", "addr", a.cfg.HTTPAddr)
		}
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
		sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(sdCtx)
		return nil
	case err := <-errCh:
		return err
	}
}
