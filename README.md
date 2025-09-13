# protomux (MVP skeleton)

Protobuf-over-WebSocket framework (Fiber-like feel) – early skeleton.

## Features (in progress)
- Unary request/response via typed protobuf messages (dispatch by request type name)
- Envelope framing (version, flags, correlation id, type name, payload)
- JWT auth on upgrade
- Middleware chain (Recovery, Logging placeholder, RateLimit)
- Heartbeats (ping every interval)
- Server push (correlation id 0)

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
