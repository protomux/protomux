# protomux (MVP skeleton)

Protobuf-over-WebSocket framework (Fiber-like feel) – early skeleton.

## Features (in progress)
- Unary request/response via typed protobuf messages (dispatch by request type name)
- Envelope framing (version, flags, correlation id, type name, payload)
- JWT auth on upgrade
- Middleware chain (Recovery, Logging placeholder, RateLimit)
- Heartbeats (ping every interval)
- Server push (correlation id 0)
- Lightweight topic pub/sub over the same websocket (Subscribe/Unsubscribe + server Publish)

## Example
```
go run ./protomux/examples/basic
```
Connect with a WebSocket client to ws://localhost:8080/ws including Authorization header.

## Roadmap
- Code generation (protomux-cli) for Go + TS
- Proper protobuf marshal/unmarshal
- Error frames with structured codes
- Streaming support
- Prometheus metrics

## Pub/Sub (experimental)

Clients can subscribe to topics to receive server-pushed event messages. This is implemented with internal raw handlers:

Type names:
- `protomux.subscribe`  (client -> server) payload: UTF-8 topic string
- `protomux.unsubscribe` (client -> server) payload: UTF-8 topic string
- `protomux.ack` (server -> client) acknowledgment payload: `ok` or error text

Server side you can publish to a topic:

```go
app.Publish("chat:room:42", "chat.message", encodedMessageBytes)
```

The `typeName` in `Publish` is what clients receive (e.g. `chat.message`). CorrelationID is 0 (unsolicited push).

### Example client (TypeScript pseudo-code)
```ts
ws.send(encodeEnvelope({version:1, flags:0, correlationId:1, typeName:"protomux.subscribe", payload: utf8("chat:room:42") }))
// later receives chat.message frames
```

### External producers (HTTP/gRPC)
If you have a separate HTTP or gRPC API that mutates resources (e.g., posting a chat message), invoke `app.Publish` from that handler to fan out updates to subscribed websocket clients. Ensure the HTTP/gRPC server shares the same `*App` instance (or exposes a thin wrapper) so it can call `Publish`.

### Cleanup
Subscriptions are automatically removed when a connection closes.

### Notes
- No authorization per-topic yet (add via middleware inspecting `Ctx.JWTClaims()` and rejecting subscribe requests if needed).
- No backpressure / buffering: publishes attempt immediate write; failures are ignored for now.
- Consider namespacing topics, e.g. `chat:room:<id>`.

## Generating Protobuf Code (experimental)

Buf config is at repository root. After installing buf:

```
buf generate
```

Generated Go code: `protomux/protomux/gen/go`
Generated TS code: `client-js/generated`

You can then use `RegisterProto` with the generated request/response types.

## License
TBD

## CLI (protomux-cli)

Helper for code generation and scaffolding.

Commands:
```
protomux-cli generate                # run buf generate
protomux-cli new service <Name>      # scaffold proto service with Ping RPC
protomux-cli version                 # show version
```

Environment:
- PROTOMUX_PROTO_DIR (default: ./proto)

Example:
```
go run ./protomux/cmd/protomux-cli new service Inventory
go run ./protomux/cmd/protomux-cli generate
```

Creates `proto/examples/inventory/inventory_service.proto`.
