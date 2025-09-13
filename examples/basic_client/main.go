package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

func main() {
	var token string
	flag.StringVar(&token, "token", "", "JWT bearer token")
	flag.Parse()
	if token == "" {
		log.Fatal("--token required")
	}

	ctx := context.Background()
	h := http.Header{}
	h.Set("Authorization", "Bearer "+token)

	c, _, err := websocket.Dial(ctx, "ws://localhost:8080/ws", &websocket.DialOptions{HTTPHeader: h, Subprotocols: []string{"protomux.v1"}})
	if err != nil {
		log.Fatalf("dial error: %v", err)
	}
	defer c.Close(websocket.StatusNormalClosure, "bye")

	// Send first request and read its response
	if err := writeEnvelope(ctx, c, 1, "examples.basic.GetItemRequest", []byte{}); err != nil {
		log.Fatal(err)
	}
	if err := readOne(ctx, c); err != nil {
		log.Fatal(err)
	}
	// brief pause
	time.Sleep(200 * time.Millisecond)
	// Send second request only after first response processed
	if err := writeEnvelope(ctx, c, 2, "examples.basic.UpdateItemRequest", []byte{}); err != nil {
		log.Fatal(err)
	}
	if err := readOne(ctx, c); err != nil {
		log.Fatal(err)
	}
	// Keep open to see if server closes unexpectedly
	time.Sleep(1 * time.Second)
}

func writeEnvelope(ctx context.Context, c *websocket.Conn, cid uint64, typeName string, payload []byte) error {
	w, err := c.Writer(ctx, websocket.MessageBinary)
	if err != nil {
		return err
	}
	if _, err = w.Write([]byte{1, 0}); err != nil {
		return err
	}
	var buf [10]byte
	n := binary.PutUvarint(buf[:], cid)
	w.Write(buf[:n])
	n = binary.PutUvarint(buf[:], uint64(len(typeName)))
	w.Write(buf[:n])
	w.Write([]byte(typeName))
	n = binary.PutUvarint(buf[:], uint64(len(payload)))
	w.Write(buf[:n])
	w.Write(payload)
	return w.Close()
}

func readOne(ctx context.Context, c *websocket.Conn) error {
	_, r, err := c.Reader(ctx)
	if err != nil {
		return err
	}
	br := bufio.NewReader(r)
	ver, _ := br.ReadByte()
	flags, _ := br.ReadByte()
	cid, _ := binary.ReadUvarint(br)
	tnLen, _ := binary.ReadUvarint(br)
	tnb := make([]byte, tnLen)
	br.Read(tnb)
	plen, _ := binary.ReadUvarint(br)
	pb := make([]byte, plen)
	br.Read(pb)
	// Drain any remaining bytes in this frame to satisfy coder/websocket contract.
	io.Copy(io.Discard, br)
	fmt.Printf("recv: ver=%d flags=%d cid=%d type=%s payload=%dB time=%s\n", ver, flags, cid, string(tnb), plen, time.Now().Format(time.RFC3339Nano))
	return nil
}
