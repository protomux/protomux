package protomux

import (
	"encoding/binary"
	"errors"
	"io"
)

// Envelope is the parsed wire frame containing the protocol metadata and payload.
// It represents a single message in the protomux wire protocol.
type Envelope struct {
	Version       byte   // Protocol version (currently 1)
	Flags         byte   // Bitmask of flags (compressed, error, stream, etc.)
	CorrelationID uint64 // Request-response correlation identifier
	TypeName      string // Protobuf message type name or custom type identifier
	Payload       []byte // Message payload (protobuf encoded or raw bytes)
}

// ErrTooLarge indicates that a message or field exceeds the configured maximum size.
var ErrTooLarge = errors.New("payload too large")

func encodeEnvelope(w io.Writer, e *Envelope) error {
	// Simplistic encoding; optimize later.
	buf := []byte{e.Version, e.Flags}
	if _, err := w.Write(buf); err != nil {
		return err
	}
	if err := writeVarint(w, e.CorrelationID); err != nil {
		return err
	}
	if err := writeString(w, e.TypeName); err != nil {
		return err
	}
	if err := writeVarint(w, uint64(len(e.Payload))); err != nil {
		return err
	}
	if _, err := w.Write(e.Payload); err != nil {
		return err
	}
	return nil
}

func decodeEnvelope(r io.ByteReader, max int) (*Envelope, error) {
	version, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	flags, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	cid, err := readVarint(r)
	if err != nil {
		return nil, err
	}
	tn, err := readString(r, max)
	if err != nil {
		return nil, err
	}
	plen, err := readVarint(r)
	if err != nil {
		return nil, err
	}
	if plen > uint64(max) {
		return nil, ErrTooLarge
	}
	payload := make([]byte, int(plen))
	for i := 0; i < int(plen); i++ {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		payload[i] = b
	}
	return &Envelope{Version: version, Flags: flags, CorrelationID: cid, TypeName: tn, Payload: payload}, nil
}

func writeVarint(w io.Writer, v uint64) error {
	var buf [10]byte
	n := binary.PutUvarint(buf[:], v)
	_, err := w.Write(buf[:n])
	return err
}

func readVarint(r io.ByteReader) (uint64, error) { return binary.ReadUvarint(r) }

func writeString(w io.Writer, s string) error {
	if err := writeVarint(w, uint64(len(s))); err != nil {
		return err
	}
	_, err := w.Write([]byte(s))
	return err
}

func readString(r io.ByteReader, max int) (string, error) {
	ln, err := readVarint(r)
	if err != nil {
		return "", err
	}
	if ln > uint64(max) {
		return "", ErrTooLarge
	}
	b := make([]byte, int(ln))
	for i := 0; i < int(ln); i++ {
		v, err := r.ReadByte()
		if err != nil {
			return "", err
		}
		b[i] = v
	}
	return string(b), nil
}
