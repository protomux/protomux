package protomux

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestConnectionAdmissionControl(t *testing.T) {
	t.Run("MaxConnections enforced", func(t *testing.T) {
		app := New(&Config{
			MaxConnections: 5,
			Debug:          true,
		})

		srv := httptest.NewServer(app)
		defer srv.Close()

		wsURL := "ws" + srv.URL[4:] // replace http with ws

		// Open 5 connections (should succeed)
		var conns []*websocket.Conn
		for i := 0; i < 5; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			ws, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
				Subprotocols: []string{"protomux.v1"},
			})
			if err != nil {
				t.Fatalf("connection %d should succeed: %v (status: %v)", i, err, resp)
			}
			conns = append(conns, ws)
		}

		// 6th connection should be rejected with 503
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		ws, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
			Subprotocols: []string{"protomux.v1"},
		})
		if err == nil {
			ws.Close(websocket.StatusNormalClosure, "")
			t.Fatal("6th connection should have been rejected")
		}
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", resp.StatusCode)
		}
		retryAfter := resp.Header.Get("Retry-After")
		if retryAfter == "" {
			t.Error("expected Retry-After header")
		}

		// Close one connection and verify we can connect again
		conns[0].Close(websocket.StatusNormalClosure, "")
		time.Sleep(100 * time.Millisecond) // give cleanup time to run

		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel2()

		ws, resp, err = websocket.Dial(ctx2, wsURL, &websocket.DialOptions{
			Subprotocols: []string{"protomux.v1"},
		})
		if err != nil {
			t.Fatalf("connection after cleanup should succeed: %v (status: %v)", err, resp)
		}
		conns[0] = ws

		// Cleanup
		for _, c := range conns {
			if c != nil {
				c.Close(websocket.StatusNormalClosure, "")
			}
		}
	})

	t.Run("MaxUpgradesPerSec enforced", func(t *testing.T) {
		app := New(&Config{
			MaxUpgradesPerSec: 5, // 5 per second
			MaxConnections:    100,
			Debug:             true,
		})

		srv := httptest.NewServer(app)
		defer srv.Close()

		wsURL := "ws" + srv.URL[4:]

		// Try to open 20 connections as fast as possible
		var wg sync.WaitGroup
		rejections := atomic.Int32{}
		successes := atomic.Int32{}

		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()

				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()

				ws, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
					Subprotocols: []string{"protomux.v1"},
				})
				if err != nil {
					if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
						rejections.Add(1)
						// Verify Retry-After header
						if resp.Header.Get("Retry-After") == "" {
							t.Error("expected Retry-After header on 429")
						}
					}
					return
				}
				successes.Add(1)
				defer ws.Close(websocket.StatusNormalClosure, "")
			}()
		}

		wg.Wait()

		// Should have some rejections due to rate limiting
		if rejections.Load() == 0 {
			t.Error("expected some rate limit rejections")
		}
		if successes.Load() == 0 {
			t.Error("expected some successful connections")
		}

		t.Logf("Rate limit test: %d successes, %d rejections", successes.Load(), rejections.Load())
	})

	t.Run("No limits when config is 0", func(t *testing.T) {
		app := New(&Config{
			MaxConnections:    0, // unlimited
			MaxUpgradesPerSec: 0, // unlimited
		})

		srv := httptest.NewServer(app)
		defer srv.Close()

		wsURL := "ws" + srv.URL[4:]

		// Should be able to open many connections quickly
		var conns []*websocket.Conn
		for i := 0; i < 20; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			ws, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
				Subprotocols: []string{"protomux.v1"},
			})
			if err != nil {
				t.Fatalf("connection %d should succeed with no limits: %v (status: %v)", i, err, resp)
			}
			conns = append(conns, ws)
		}

		// Cleanup
		for _, c := range conns {
			c.Close(websocket.StatusNormalClosure, "")
		}
	})
}

func TestSemaphoreCleanup(t *testing.T) {
	app := New(&Config{
		MaxConnections: 2,
		Debug:          true,
	})

	srv := httptest.NewServer(app)
	defer srv.Close()

	wsURL := "ws" + srv.URL[4:]

	// Open and close connections multiple times to verify cleanup
	for round := 0; round < 3; round++ {
		t.Logf("Round %d", round)

		// Open 2 connections
		var conns []*websocket.Conn
		for i := 0; i < 2; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			ws, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
				Subprotocols: []string{"protomux.v1"},
			})
			if err != nil {
				t.Fatalf("round %d, connection %d failed: %v (status: %v)", round, i, err, resp)
			}
			conns = append(conns, ws)
		}

		// Close them
		for _, c := range conns {
			c.Close(websocket.StatusNormalClosure, "")
		}

		// Wait for cleanup
		time.Sleep(100 * time.Millisecond)

		// Verify semaphore was released by checking channel length
		// (this is a bit indirect but effective)
		if len(app.connSemaphore) != 0 {
			t.Errorf("round %d: semaphore not fully released, len=%d", round, len(app.connSemaphore))
		}
	}
}
