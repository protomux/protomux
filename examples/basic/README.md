# Minimal Item Service Example

This nested example (`protomux/protomux/examples/basic`) demonstrates the smallest possible setup using protomux inside the library workspace.

## Proto
`item_service.proto` with:
```
option go_package = "basic/generated;basicpb";
```
Generated Go code lives in `generated/`.

### Generate Go Code
From `protomux/protomux/examples/basic` directory:
```bash
protoc \
  --go_out=paths=source_relative:generated \
  --go-grpc_out=paths=source_relative:generated \
  item_service.proto
```
Requires `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc` in PATH.

## Run Server
```bash
go run .
```
(Starts on :8080 unless code changed.)

## Test With A Raw WebSocket Client
You can connect (binary) and send framed requests using the envelope spec documented in the Book example, with type names matching the proto messages you registered.

## Notes
- This module declares `module basic` in its own `go.mod`. It is separate from the root module. Use `replace` in consumers for local development if needed.
- Prefer using the top-level Book example for richer features (client + manual TS codecs). This minimal one focuses on server only.
