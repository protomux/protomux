# protomux

Protobuf-over-WebSocket application framework for Go with a lightweight, Fiber-inspired developer experience. Provides typed unary RPC, server push, pub/sub, middleware, and JWT auth over a single WebSocket upgraded HTTP endpoint. Still experimental / evolving.

> Wire protocol version: `v1` (subprotocol `protomux.v1`).

## Why

Consolidate real‑time request/response, push notifications, and topic fan‑out (pub/sub) over one durable WebSocket instead of juggling REST + gRPC + ad‑hoc WS channels. Keep protobuf schemas and generate clients (Go / TS) while staying minimal.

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

Planned / Roadmap:
* Streaming RPC (open / message / close flags already reserved)
* Rich error model + standard codes mapping
* Observability: metrics (Prometheus), structured logging helpers
* Codegen improvements & schema registry style tooling
* Per‑topic auth hooks & presence APIs
* Compression flag support

## Install

```bash
go get github.com/protomux/protomux/protomux
```

Import path: `github.com/protomux/protomux/protomux`

### CORS

Use the CORS upgrade middleware from `middleware/cors` to restrict origins at handshake time:

```go
app.UseUpgrade(mwcors.New([]string{"https://app.example.com", "http://localhost:*"}))
```

Allowed patterns:
* Exact origin match (scheme + host[:port]) case insensitive
* Prefix wildcard using a trailing `*` (e.g. `http://localhost:*` or `https://dev-*`) 
* Single `*` allows any origin (not recommended for production)


Minimum Go version: 1.25 (see `go.mod`).

## Quick Start (Go Server)

```go
package main

import (
	"context"
	"log"
	"github.com/protomux/protomux/protomux"
	mwrecovery "github.com/protomux/protomux/protomux/middleware/recovery"
	mwlogging "github.com/protomux/protomux/protomux/middleware/logging"
	mwrequestid "github.com/protomux/protomux/protomux/middleware/requestid"
	mwrate "github.com/protomux/protomux/protomux/middleware/ratelimit"
	mwjwt "github.com/protomux/protomux/protomux/middleware/jwt"
	mwcors "github.com/protomux/protomux/protomux/middleware/cors"
	mwbasic "github.com/protomux/protomux/protomux/middleware/basicauth"
	examplepb "github.com/your/module/server/gen/go/examples/basic" // adjust to your generated path
)

func main() {
		app := protomux.New(nil) // default config (:3000, heartbeat 30s, etc.)

		// Upgrade middleware
		app.UseUpgrade(
			mwcors.Upgrade([]string{"https://app.example.com", "http://localhost:*"}),
			mwjwt.Upgrade([]byte("dev-secret")),
			mwbasic.Upgrade("admin", "s3cr3t"),
		)

		// Middleware chain (order matters)
		app.Use(
			mwrequestid.Middleware(),
			mwrecovery.Middleware(),
			mwlogging.Middleware(),
			mwrate.Middleware(),
		)

		// Register protobuf unary handler
		_ = app.RegisterProto(&examplepb.PingRequest{}, &examplepb.PingResponse{}, func(c *protomux.Ctx, in proto.Message) (proto.Message, error) {
				req := in.(*examplepb.PingRequest)
				return &examplepb.PingResponse{Id: req.Id, Message: "pong"}, nil
		})

		// Run until Ctrl+C
		if err := app.ListenAndServe(context.Background()); err != nil { log.Fatal(err) }
}
```

The server upgrades on `GET /ws`.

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

Add per-topic authorization by writing an upgrade middleware or a standard middleware that inspects JWT claims via:

```go
claims, _ := mwjwt.JWTClaimsFromContext(c.BaseContext())
```
when it sees a subscribe request.

## Middleware

```go
app.Use(mwrequestid.Middleware(), mwrecovery.Middleware(), mwlogging.Middleware(), mwrate.Middleware())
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
app.UseUpgrade(
	mwcors.New([]string{"https://app.example.com", "http://localhost:*"}),
	mwjwt.Upgrade(secret),
	mwbasic.Upgrade("admin", "s3cr3t"),
)

// BREAKING: legacy helper functions removed; import subpackages instead.
```

It can reject the handshake by returning an error.

## JWT Auth

`middleware/jwt.Upgrade(secret)` validates a Bearer token from the `Authorization` header. On success, claims are attached to the connection context; access them with:

```go
claims, _ := mwjwt.JWTClaimsFromContext(c.BaseContext())
```

## Error Frames

Errors are replied with `Flags` including `FlagError` and a binary payload: `varint(code) | varint(msgLen) | msg`. (Subject to change.)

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

## Internal Wire Format (Draft)

Binary fields in order:
1. Version (1 byte)
2. Flags (1 byte) – includes reserved bits for streaming & compression
3. CorrelationID (uvarint)
4. TypeName length + bytes (uvarint + bytes)
5. Payload length + bytes (uvarint + bytes)

Subject to change; treat as unstable until 1.0.

## Streaming (Planned)

Flags reserved: `FlagStreamOpen`, `FlagStreamMsg`, `FlagStreamClose`. No user API yet.

## Contributing / Dev

Clone and run examples. Enable debug logging by constructing with config:

```go
app := protomux.New(&protomux.Config{Debug: true})
```

## License
TBD (intent is permissive, e.g. MIT/Apache2 – final choice pending).

---
Experimental software: APIs and wire format may shift. Feedback & issues welcome.
