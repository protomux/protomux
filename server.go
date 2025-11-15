package protomux

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// ListenAndServe starts the HTTP/WebSocket server and blocks until context cancellation
// or a fatal listen error occurs. It creates an http.Server with the configured address
// and timeouts, then listens for incoming connections. When the context is canceled,
// it performs a graceful shutdown with a 5-second timeout.
// Returns nil on successful shutdown, or an error if the server fails to start.
func (a *App) ListenAndServe(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	errCh := make(chan error, 1)
	httpSrv := &http.Server{Addr: a.cfg.HTTPAddr, Handler: a, ReadTimeout: a.cfg.ReadTimeout, WriteTimeout: a.cfg.WriteTimeout, IdleTimeout: a.cfg.IdleTimeout}
	go func() {
		if a.cfg.Debug {
			a.cfg.Logger.Info("protomux listening", "addr", a.cfg.HTTPAddr)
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
