# protomux

Protobuf-over-WebSocket application framework for Go with a lightweight, Fiber-inspired developer experience. Provides typed unary RPC, server push, pub/sub, middleware, and JWT auth over a single WebSocket upgraded HTTP endpoint. Still experimental / evolving.

> Wire protocol version: `v1` (subprotocol `protomux.v1`).

## Why

Consolidate real‑time request/response, push notifications, and topic fan‑out (pub/sub) over one durable WebSocket instead of juggling REST + gRPC + ad‑hoc WS channels. Keep protobuf schemas and generate clients (Go / TS) while staying minimal.

**JavaScript/TypeScript Client**: Use [`@protomux/client`](../client-js/README.md) for browser and Node.js applications.

## Pros and Cons vs REST Frameworks

### Compared to Go ServeMux, Fiber, Echo, Gin, etc.

**Pros:**
* **Single persistent connection** – no handshake overhead per request; lower latency for frequent interactions
* **Bidirectional by design** – server can push notifications/events to clients without polling or SSE workarounds
* **Built-in pub/sub** – topic subscriptions and fan-out included; no need for separate Redis/NATS integration for basic use cases
* **Type safety with protobuf** – request/response contracts enforced at compile time with code generation for Go and TypeScript
* **Correlation-based RPC** – client controls request IDs for easier debugging and request tracking
* **Consolidated real-time stack** – one framework for RPC, push, and pub/sub instead of REST + WebSocket + message broker
* **Lower connection overhead** – single WebSocket vs multiple HTTP/2 streams; can support more concurrent clients per server
* **Automatic serialization** – protobuf marshal/unmarshal handled by framework; no manual JSON encoding

**Cons:**
* **WebSocket-only** – no HTTP/REST fallback; requires WebSocket support in clients and infrastructure (some proxies/firewalls may block)
* **Not RESTful** – doesn't follow REST conventions; can't be consumed by generic HTTP clients, curl, or browser fetch without a JS client
* **Less mature ecosystem** – REST frameworks have decades of tooling, middleware, and community libraries; protomux is experimental
* **Harder to cache** – HTTP caching (CDN, browser cache, ETag/If-None-Match) doesn't apply; must implement application-level caching
* **Load balancer complexity** – sticky sessions or connection-aware routing required; can't distribute requests as freely as stateless HTTP
* **Debugging challenges** – can't inspect traffic with standard HTTP tools; need WebSocket-specific debugging (browser DevTools, wireshark with filters)
* **No incremental adoption** – WebSocket is all-or-nothing; REST APIs allow gradual migration endpoint by endpoint
* **Connection state management** – must handle reconnection logic, heartbeats, and connection lifecycle; HTTP requests are stateless
* **Protobuf learning curve** – team must learn proto3 syntax and tooling; JSON is more universally understood
* **Limited HTTP semantics** – no status codes (200, 404, 500), no HTTP headers, no content negotiation; errors are application-level
* **Firewall/proxy challenges** – some corporate networks or restrictive environments block WebSocket; HTTP is universally allowed

**When to choose protomux:**
* Building real-time applications (chat, dashboards, live collaboration)
* Need bidirectional communication or server push
* Frequent small messages where connection overhead matters
* Internal services or controlled client environments
* Want type safety and code generation for API contracts
* Building from scratch without existing REST APIs

**When to choose REST frameworks:**
* Public-facing APIs consumed by diverse clients
* Need HTTP caching, CDN integration, or browser-native fetch
* Integrating with existing REST ecosystem and tooling
* Stateless request/response pattern is sufficient
* Progressive enhancement or gradual migration requirements
* Simple CRUD operations without real-time needs
* Must support environments where WebSocket is blocked

## Status
MVP: usable for prototypes and internal tools. Expect breaking changes before 1.0.

## Features
* Unary protobuf RPC (`RegisterProto`) with automatic marshal/unmarshal
* Raw handlers for non-protobuf binary/text payload experimentation
* Envelope framing: version | flags | correlation id | type name | payload
* Correlation based request/response (client chooses correlation id > 0)
* Server push messages (correlation id 0)
* Lightweight topic pub/sub (subscribe/unsubscribe + server side `Publish`)
* Middleware chain (import individual subpackages: recovery, logging, requestid, ratelimit)
* Upgrade middleware (cors, basicauth, jwt) to validate before accepting
* JWT auth (HS* shared secret) attaches claims to connection context (now in `middleware/jwt`)
* Heartbeats (WebSocket pings) & idle/read/write timeouts
* Basic error frames with code + message (internal encoding)
* Backpressure‑aware rate limiting (token bucket per connection)
* **Connection admission control** (thundering herd prevention) with configurable max connections and upgrade rate limiting

Planned / Roadmap:
* Streaming RPC (open / message / close flags already reserved)
* Rich error model + standard codes mapping
* Observability: metrics (Prometheus), structured logging helpers
* Codegen improvements & schema registry style tooling
* Per‑topic auth hooks & presence APIs
* Compression flag support

## Internal Wire Format (Draft)

Binary fields in order:
1. Version (1 byte)
2. Flags (1 byte) – includes reserved bits for streaming & compression
3. CorrelationID (uvarint)
4. TypeName length + bytes (uvarint + bytes)
5. Payload length + bytes (uvarint + bytes)

Subject to change; treat as unstable until 1.0.


## Install

```bash
go get github.com/protomux/protomux
```

Import path: `github.com/protomux/protomux`

Minimum Go version: 1.25 (see `go.mod`).

## Client Libraries

### JavaScript/TypeScript

**[@protomux/client](../client-js/README.md)** - WebSocket client for browser and Node.js

```bash
npm install @protomux/client
```

Features:
- Tiny (~no deps) core with envelope encode/decode
- Full ts-proto integration with typed `send()` and `onMessage()` helpers
- Push frames (correlation ID = 0) dispatch + per-type listeners
- Topic subscribe/unsubscribe helpers
- Structured error handling with `ProtomuxError`
- Deadline support and AbortSignal cancellation
- Custom HTTP headers for WebSocket upgrade (Node environments)

Quick example:
```typescript
import { ProtomuxClient } from '@protomux/client';

const client = new ProtomuxClient('ws://localhost:3000/ws');

// Typed RPC call
const resp = await client.send(
  'examples.book.ListBooksRequest',
  {},
  ListBooksRequest,
  ListBooksResponse
);

// Listen for push events
client.onMessage('examples.book.BookCreatedEvent', BookCreatedEvent, (event) => {
  console.log('New book:', event.book);
});
```

See the [client-js README](../client-js/README.md) for full API documentation.

## Quick Start (Go Server)

```go
package main

import (
	"context"
	"log/slog"
	"os/signal"
	"syscall"
	"time"

	"github.com/protomux/protomux"
	"github.com/protomux/protomux/middleware/jwt"
	"github.com/protomux/protomux/middleware/basicauth"
	"github.com/protomux/protomux/middleware/recovery"
	"github.com/protomux/protomux/middleware/logging"
	"github.com/protomux/protomux/middleware/requestid"
	"github.com/protomux/protomux/middleware/ratelimit"
	"google.golang.org/protobuf/proto"
	examplepb "github.com/your/module/server/gen/go/examples/basic" // adjust to your generated path
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app := protomux.New(&protomux.Config{
		HeartbeatInterval: 30 * time.Second,
		HTTPAddr:          ":3000",
		Debug:             true,
	})

	// Set origin patterns for CORS (WebSocket handshake)
	app.SetOriginPatterns([]string{"http://localhost:*", "https://app.example.com"})

	// Upgrade middleware (runs before WebSocket accept)
	app.UseUpgrade(
		jwt.New([]byte("dev-secret")),
		// basicauth.New("admin", "s3cr3t"), // optional
	)

	// Request middleware chain (order matters)
	app.Use(
		requestid.Middleware(),
		recovery.Middleware(),
		logging.Middleware(),
		ratelimit.Middleware(),
	)

	// Register protobuf unary handler
	app.RegisterProto(&examplepb.PingRequest{}, &examplepb.PingResponse{}, 
		func(c *protomux.Ctx, in proto.Message) (proto.Message, error) {
			req := in.(*examplepb.PingRequest)
			return &examplepb.PingResponse{Id: req.Id, Message: "pong"}, nil
		})

	// Run until signal
	if err := app.ListenAndServe(ctx); err != nil {
		slog.Error("server error", "error", err)
	}
}
```

The server listens on the configured address (default `:3000`) and upgrades WebSocket requests on any path (typically `/ws`).

## Pub/Sub

Client subscribes by sending a raw envelope:

`typeName = protomux.subscribe`, payload = UTF‑8 topic string.

Server publishes with:

```go
app.Publish("chat:room:42", "chat.message", encodedPayload)
```

Published frames always have `CorrelationID = 0` and `TypeName = chat.message` (custom event name you pass in).

Unsubscribe: `typeName = protomux.unsubscribe` with same topic payload. An `ack` reply (`protomux.ack`) returns `ok` or an error text.

Subscriptions are cleaned up on connection close.

Add per-topic authorization by inspecting JWT claims in an authorizer:

```go
claims, _ := protomux.JWTClaimsFromContext(c.BaseContext())
```
when it sees a subscribe request.

## Middleware

Available middleware packages (import from `github.com/protomux/protomux/middleware/*`):
* `recovery` – panic recovery
* `logging` – structured request logging
* `requestid` – request ID generation and propagation
* `ratelimit` – per-connection token bucket rate limiting
* `jwt` – JWT authentication (upgrade middleware)
* `basicauth` – HTTP Basic auth (upgrade middleware)

Request middleware:

```go
import (
	"github.com/protomux/protomux/middleware/requestid"
	"github.com/protomux/protomux/middleware/recovery"
	"github.com/protomux/protomux/middleware/logging"
	"github.com/protomux/protomux/middleware/ratelimit"
)

app.Use(
	requestid.Middleware(),
	recovery.Middleware(),
	logging.Middleware(),
	ratelimit.Middleware(),
)
```

Implement your own:

```go
func Metrics() protomux.Middleware {
	return func(c *protomux.Ctx) error {
		start := time.Now()
		err := c.Next()
		record(c.TypeName(), time.Since(start), err)
		return err
	}
}
```

Upgrade middleware runs before the WebSocket handshake:

```go
import (
	"github.com/protomux/protomux/middleware/jwt"
	"github.com/protomux/protomux/middleware/basicauth"
)

app.UseUpgrade(
	jwt.New([]byte("your-secret")),
	basicauth.New("admin", "s3cr3t"),
)
```

It can reject the handshake by returning an error.

## CORS / Origin Control

Use `SetOriginPatterns` to restrict WebSocket origins at handshake time:

```go
app.SetOriginPatterns([]string{"https://app.example.com", "http://localhost:*"})
```

Allowed patterns:
* Exact origin match (scheme + host[:port]) case insensitive
* Prefix wildcard using a trailing `*` (e.g. `http://localhost:*` or `https://dev-*`) 
* Single `*` allows any origin (not recommended for production)

## JWT Auth

`middleware/jwt.New(secret)` validates a Bearer token from the `Authorization` header during the WebSocket upgrade. If a valid token is present, claims are attached to the connection context; access them with:

```go
import "github.com/protomux/protomux"

claims, _ := protomux.JWTClaimsFromContext(c.BaseContext())
```

The JWT middleware is **optional** – it allows connections without tokens but validates and attaches claims when present. Use `RegisterWithAuth` to enforce authentication on specific handlers:

```go
adminAuth := func(c *protomux.Ctx) error {
	claims, _ := protomux.JWTClaimsFromContext(c.BaseContext())
	if claims == nil {
		return errors.New("missing claims")
	}
	if v, ok := claims["role"]; !ok || v != "admin" {
		return errors.New("forbidden: admin role required")
	}
	return nil
}

app.RegisterWithAuth("admin.echo", "admin.ok", adminAuth, 
	func(c *protomux.Ctx, payload any) (any, error) {
		return payload, nil
	})
```

## Error Frames

Errors are replied with `Flags` including `FlagError` and a binary payload (v1 structured):

`code(varint) | msgLen(varint) | msg | detailsCount(varint) | repeated( detailTypeLen(varint) | detailType | detailPayloadLen(varint) | detailPayload )`

`detailsCount` may be zero.

Helper: `Ctx.ReplyError(code, msg, details...)`.

You can attach typed binary details (e.g. serialized protobuf) with a short `detailType` string (e.g. a proto full name or MIME).

Planned: map selected error codes to HTTP / gRPC equivalents.

### Deadlines & Cancellation (Experimental)

Two new flags are introduced:
* `FlagDeadline` – request payload is prefixed with a varint deadline timeout in milliseconds. The server creates a context with that timeout for the handler. The remainder of the payload is the original request body.
* `FlagCancel` – a frame with this flag set and the original `CorrelationID` cancels an in‑flight request (no payload processing).

Client flow for deadline:
1. Build original protobuf bytes `reqBytes`.
2. Encode timeout (e.g. 1500 ms) as varint prefix + append `reqBytes`.
3. Set `Flags |= FlagDeadline` and send.

To cancel: send an empty frame (payload can be empty) with `Flags |= FlagCancel` and the same `CorrelationID`.

On timeout or cancellation the server will cancel the handler context; if a reply is still possible it should send an error with an appropriate code (`CodeCanceled` or `CodeDeadlineExceeded` – once defined; currently use `CodeCanceled`).

## Code Generation / CLI

`protomux-cli` assists with protoc generation and scaffolding services.

Install (during development):

```bash
go run ./protomux/cmd/protomux-cli version
```

Generate Go (and optional TS) code for all `.proto` files:

```bash
protomux-cli generate --proto-dir=examples/basic/proto \
	--out-dir=examples/basic/server/generated \
	--ts-out=examples/basic/client-react/src/gen/proto
```

Scaffold a new service proto:

```bash
protomux-cli new service Inventory --proto-dir=proto --out-dir=server/gen/go
```

Key flags:
* `--proto-dir` (default `proto`)
* `--out-dir` (Go output, default `server/gen/go`)
* `--ts-out` + `--ts-plugin` (`protoc-gen-es` or `protoc-gen-ts`) for TypeScript generation

The scaffold creates `<proto-dir>/examples/inventory/inventory_service.proto` with a Ping RPC.



## Streaming (Planned)

Flags reserved: `FlagStreamOpen`, `FlagStreamMsg`, `FlagStreamClose`. No user API yet.

## Examples

The repository includes three complete example applications demonstrating different features:

### Basic Service (`examples/basic`)
A simple Book CRUD service demonstrating:
* Protobuf request/response handlers (`ListBooks`, `CreateBook`)
* In-memory store with domain models separate from protobuf types
* TypeScript clients with generated protobuf types (ts-proto)
* Go server using `RegisterProto`

**Run:** `cd examples/basic/server && go run .` (server on `:3000`)  
**Clients:** Node.js client in `client-node/`, React app in `client-react/`

See [`examples/basic/README.md`](../examples/basic/README.md) for details.

### Chat Application (`examples/chat`)
Real-time chat demonstrating:
* Topic-based pub/sub (`chat:room:<room>`)
* Server-side event publishing (`MessageEvent`, `PresenceEvent`)
* React client with subscriptions
* External HTTP API for posting messages

**Run:** `cd examples/chat/server && go run .` (server on `:8085`)  
**Client:** React app in `client-react/` (Vite dev server on `:5174`)

See [`examples/chat/README.md`](../examples/chat/README.md) for details.

### JWT Authentication (`examples/jwt`)
Secure WebSocket with JWT showing:
* JWT upgrade middleware (`jwt.New`)
* Protected handlers with custom authorization
* Token generation helper
* Node.js client with Bearer token

**Run:** `cd examples/jwt/server && go run .` (server on `:3000`)  
**Client:** Node.js client in `client-node/`  
**Token:** `go run ./protomux/tools/jwt-generate` to mint tokens

See [`examples/jwt/README.md`](../examples/jwt/README.md) for details.

All examples include their own READMEs with specific setup instructions and code generation steps.

## Connection Admission Control

Protomux includes built-in protection against thundering herd problems:

```go
app := protomux.New(&protomux.Config{
    MaxConnections:    10000,  // Maximum concurrent connections
    MaxUpgradesPerSec: 100,    // Rate limit on new connections
    // ... other config
})
```

This prevents connection storms from overwhelming your server during:
- Server restarts (mass reconnections)
- Network issues (sudden reconnection bursts)
- DDoS attacks (connection flooding)

When limits are exceeded:
- **Rate limit** → `429 Too Many Requests` with `Retry-After` header
- **Connection limit** → `503 Service Unavailable` with `Retry-After` header

See [THUNDERING_HERD.md](THUNDERING_HERD.md) for:
- Detailed explanation of the problem
- Configuration recommendations
- Client-side retry strategies
- Capacity planning guidance
- Advanced patterns (per-user limits, circuit breakers)

## Contributing / Dev

Clone and run examples. Enable debug logging by constructing with config:

```go
app := protomux.New(&protomux.Config{Debug: true})
```

## License

MIT License - see [LICENSE](LICENSE) file for details.

---
Experimental software: APIs and wire format may shift. Feedback & issues welcome.
