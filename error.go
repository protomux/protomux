package protomux

import (
	"encoding/binary"
)

// encodeError creates a simple binary payload for error frames: code(varint) | msgLen(varint) | msg bytes
func encodeError(code Code, msg string) []byte {
	// rough upper bound
	buf := make([]byte, 0, 16+len(msg))
	var tmp [10]byte
	n := binary.PutUvarint(tmp[:], uint64(code))
	buf = append(buf, tmp[:n]...)
	n = binary.PutUvarint(tmp[:], uint64(len(msg)))
	buf = append(buf, tmp[:n]...)
	buf = append(buf, msg...)
	return buf
}
