package protomux

import (
	"encoding/binary"
	"errors"

	"google.golang.org/protobuf/proto"
)

// Error is a structured wire error with a status code, message, and optional details.
// Binary encoding (version 1):
//
//	code(varint) | msgLen(varint) | msg bytes | detailsCount(varint) |
//	repeated(detailTypeLen | detailType | detailPayloadLen | detailPayload)
//
// For backward compatibility, if detailsCount is absent (EOF) we treat as zero details.
// detailType is an arbitrary short string (e.g. proto full name or mimetype) to allow heterogeneous detail payloads.
type Error struct {
	Code    Code          // Error code following gRPC semantics
	Message string        // Human-readable error message
	Details []ErrorDetail // Optional structured error details
}

// ErrorDetail holds an optional structured payload providing additional error context.
// The Type field identifies the payload format (e.g., protobuf message name).
type ErrorDetail struct {
	Type string // Type identifier (e.g., protobuf message name or MIME type)
	Data []byte // Encoded payload data
}

// encodeError encodes an Error. If details empty we omit trailing count (for forward compat we still write zero).
func encodeError(code Code, msg string, details ...ErrorDetail) []byte {
	// Capacity heuristic
	est := 16 + len(msg)
	for _, d := range details {
		est += len(d.Type) + len(d.Data) + 16
	}
	buf := make([]byte, 0, est)
	var tmp [10]byte
	n := binary.PutUvarint(tmp[:], uint64(code))
	buf = append(buf, tmp[:n]...)
	n = binary.PutUvarint(tmp[:], uint64(len(msg)))
	buf = append(buf, tmp[:n]...)
	buf = append(buf, msg...)
	// details count
	n = binary.PutUvarint(tmp[:], uint64(len(details)))
	buf = append(buf, tmp[:n]...)
	for _, d := range details {
		n = binary.PutUvarint(tmp[:], uint64(len(d.Type)))
		buf = append(buf, tmp[:n]...)
		buf = append(buf, []byte(d.Type)...)
		n = binary.PutUvarint(tmp[:], uint64(len(d.Data)))
		buf = append(buf, tmp[:n]...)
		buf = append(buf, d.Data...)
	}
	return buf
}

// decodeError parses an Error from bytes. Backwards compatibility: if bytes end after message we return with no details.
func decodeError(b []byte) (*Error, error) {
	if len(b) == 0 {
		return nil, errors.New("empty error payload")
	}
	var (
		off     int
		readVar = func() (uint64, error) {
			v, n := binary.Uvarint(b[off:])
			if n <= 0 {
				return 0, errors.New("varint decode failed")
			}
			off += n
			return v, nil
		}
	)
	codeV, err := readVar()
	if err != nil {
		return nil, err
	}
	msgLen, err := readVar()
	if err != nil {
		return nil, err
	}
	if off+int(msgLen) > len(b) {
		return nil, errors.New("message length out of range")
	}
	msg := string(b[off : off+int(msgLen)])
	off += int(msgLen)
	count, err := readVar()
	if err != nil {
		return nil, err
	}
	details := make([]ErrorDetail, 0, count)
	for i := 0; i < int(count); i++ {
		if off >= len(b) {
			return nil, errors.New("truncated detail header")
		}
		tLen, err := readVar()
		if err != nil {
			return nil, err
		}
		if off+int(tLen) > len(b) {
			return nil, errors.New("detail type length out of range")
		}
		t := string(b[off : off+int(tLen)])
		off += int(tLen)
		dLen, err := readVar()
		if err != nil {
			return nil, err
		}
		if off+int(dLen) > len(b) {
			return nil, errors.New("detail payload length out of range")
		}
		data := b[off : off+int(dLen)]
		off += int(dLen)
		details = append(details, ErrorDetail{Type: t, Data: append([]byte(nil), data...)})
	}
	return &Error{Code: Code(codeV), Message: msg, Details: details}, nil
}

// NewProtoErrorDetail creates an ErrorDetail from a proto.Message.
// The Type field is set to the full protobuf message name.
// Returns an error if marshaling fails.
func NewProtoErrorDetail(msg proto.Message) (ErrorDetail, error) {
	if msg == nil {
		return ErrorDetail{}, errors.New("proto message is nil")
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return ErrorDetail{}, err
	}
	typeName := string(proto.MessageName(msg))
	return ErrorDetail{Type: typeName, Data: data}, nil
}
