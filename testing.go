package protomux

import (
	"bytes"
	"context"
	"net/http/httptest"
	"testing"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"
)

// TestClient provides a convenient way to test protomux handlers without starting a real server.
// It establishes a WebSocket connection via httptest, allowing unit tests to send requests
// and receive responses without network I/O.
type TestClient struct {
	app  *App
	conn *websocket.Conn
	t    *testing.T
	seq  uint64 // correlation ID sequence
}

// NewTestClient creates a test client connected to the given app.
// The websocket connection is established via httptest, so no real network is used.
// The returned client automatically manages cleanup via t.Cleanup.
func NewTestClient(t *testing.T, app *App) *TestClient {
	t.Helper()

	// Create a test HTTP server
	srv := httptest.NewServer(app)
	t.Cleanup(func() { srv.Close() })

	// Convert http:// to ws://
	wsURL := "ws" + srv.URL[4:]

	// Connect via websocket
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"protomux.v1"},
	})
	if err != nil {
		t.Fatalf("failed to dial test server: %v", err)
	}

	t.Cleanup(func() { conn.Close(websocket.StatusNormalClosure, "test done") })

	return &TestClient{
		app:  app,
		conn: conn,
		t:    t,
		seq:  1,
	}
}

// nextCorrelationID returns a new correlation ID for requests.
func (tc *TestClient) nextCorrelationID() uint64 {
	cid := tc.seq
	tc.seq++
	return cid
}

// Call sends a raw request and waits for a response. Returns the response envelope.
// For protobuf handlers, use CallProto instead for automatic marshaling/unmarshaling.
func (tc *TestClient) Call(typeName string, payload []byte) (*Envelope, error) {
	tc.t.Helper()
	cid := tc.nextCorrelationID()

	// Send request
	req := &Envelope{
		Version:       Version,
		Flags:         0,
		CorrelationID: cid,
		TypeName:      typeName,
		Payload:       payload,
	}

	if err := tc.writeEnvelope(req); err != nil {
		return nil, err
	}

	// Read response
	return tc.readEnvelope()
}

// CallProto sends a protobuf request and unmarshals the response into out.
// If the response is an error frame, returns a TestError wrapping the decoded error.
// Returns an error if marshaling, network communication, or unmarshaling fails.
func (tc *TestClient) CallProto(in proto.Message, out proto.Message) error {
	tc.t.Helper()

	inData, err := proto.Marshal(in)
	if err != nil {
		return err
	}

	typeName := string(proto.MessageName(in))
	resp, err := tc.Call(typeName, inData)
	if err != nil {
		return err
	}

	// Check for error response
	if resp.Flags&FlagError != 0 {
		errResp, err := decodeError(resp.Payload)
		if err != nil {
			return err
		}
		return &TestError{Err: errResp}
	}

	// Unmarshal response
	if out != nil {
		if err := proto.Unmarshal(resp.Payload, out); err != nil {
			return err
		}
	}

	return nil
}

// ExpectError calls a handler with the given request and expects an error response with the specified code.
// Returns the decoded error for further assertions. Fails the test if the response is not an error
// or if the error code doesn't match.
func (tc *TestClient) ExpectError(in proto.Message, expectedCode Code) *Error {
	tc.t.Helper()

	inData, err := proto.Marshal(in)
	if err != nil {
		tc.t.Fatalf("failed to marshal request: %v", err)
	}

	typeName := string(proto.MessageName(in))
	resp, err := tc.Call(typeName, inData)
	if err != nil {
		tc.t.Fatalf("call failed: %v", err)
	}

	if resp.Flags&FlagError == 0 {
		tc.t.Fatalf("expected error response, got success")
	}

	errResp, err := decodeError(resp.Payload)
	if err != nil {
		tc.t.Fatalf("failed to decode error: %v", err)
	}

	if errResp.Code != expectedCode {
		tc.t.Fatalf("expected error code %d, got %d (message: %s)", expectedCode, errResp.Code, errResp.Message)
	}

	return errResp
}

// writeEnvelope writes an envelope to the websocket connection.
func (tc *TestClient) writeEnvelope(env *Envelope) error {
	var buf bytes.Buffer
	if err := encodeEnvelope(&buf, env); err != nil {
		return err
	}

	ctx := context.Background()
	return tc.conn.Write(ctx, websocket.MessageBinary, buf.Bytes())
}

// readEnvelope reads an envelope from the websocket connection.
func (tc *TestClient) readEnvelope() (*Envelope, error) {
	ctx := context.Background()
	_, data, err := tc.conn.Read(ctx)
	if err != nil {
		return nil, err
	}

	return decodeEnvelope(bytes.NewReader(data), tc.app.cfg.MaxMessageBytes)
}

// TestError wraps an Error for easier assertion in tests.
// It implements the error interface, returning the error message.
type TestError struct {
	Err *Error
}

// Error implements the error interface for TestError.
func (e *TestError) Error() string {
	return e.Err.Message
}

// TestHandler creates a minimal Ctx for unit testing handlers without websocket connections.
// This is useful for testing handler logic in isolation without the overhead of network connections.
// The returned Ctx has a correlation ID of 1, a test type name, and an empty locals map.
func TestHandler(t *testing.T) *Ctx {
	t.Helper()

	app := New(&Config{Debug: false})
	ctx := &Ctx{
		conn:          newConn(app, nil), // nil websocket is OK for unit tests
		correlationID: 1,
		typeName:      "test.Request",
		baseCtx:       context.Background(),
		locals:        make(map[string]any),
	}

	return ctx
}

// MockApp creates a test App instance with default config suitable for testing.
// The returned app uses a random port (":0") and disables debug logging for cleaner test output.
func MockApp() *App {
	return New(&Config{
		Debug:           false,
		HTTPAddr:        ":0", // random port
		MaxMessageBytes: 1 << 20,
	})
}
