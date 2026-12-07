package codec

import (
	"encoding/binary"
	"fmt"
)

const (
	magicByte = 0x00
	headerLen = 5 // magic byte plus a 4 byte schema ID
)

// frame builds magic byte | schema ID (big endian) | message index | payload.
// The index is a zigzag varint count followed by each element. The path [0]
// is sent as a single zero byte, which is also what an empty index encodes to.
func frame(schemaID uint32, index []int, payload []byte) []byte {
	out := make([]byte, 0, headerLen+binary.MaxVarintLen64*(len(index)+1)+len(payload))
	out = append(out, magicByte)
	out = binary.BigEndian.AppendUint32(out, schemaID)

	if len(index) == 1 && index[0] == 0 {
		out = append(out, 0)
	} else {
		out = binary.AppendVarint(out, int64(len(index)))
		for _, i := range index {
			out = binary.AppendVarint(out, int64(i))
		}
	}
	return append(out, payload...)
}

// unframe splits a framed message. The returned payload aliases data. Every
// error wraps ErrPermanent, since the same bytes fail the same way each time.
func unframe(data []byte) (schemaID uint32, index []int, payload []byte, err error) {
	if len(data) < headerLen {
		return 0, nil, nil, fmt.Errorf("%w: message is %d bytes, header needs %d", ErrPermanent, len(data), headerLen)
	}
	if data[0] != magicByte {
		return 0, nil, nil, fmt.Errorf("%w: unknown magic byte 0x%02x", ErrPermanent, data[0])
	}
	schemaID = binary.BigEndian.Uint32(data[1:headerLen])
	rest := data[headerLen:]

	count, n := binary.Varint(rest)
	if n <= 0 {
		return 0, nil, nil, fmt.Errorf("%w: unreadable message index count", ErrPermanent)
	}
	rest = rest[n:]

	switch {
	case count < 0:
		return 0, nil, nil, fmt.Errorf("%w: negative message index count %d", ErrPermanent, count)
	case count == 0:
		return schemaID, []int{0}, rest, nil
	case count > int64(len(rest)):
		// Each element takes at least one byte, so this also bounds the allocation.
		return 0, nil, nil, fmt.Errorf("%w: message index count %d exceeds the %d bytes left", ErrPermanent, count, len(rest))
	}

	index = make([]int, 0, count)
	for range count {
		v, n := binary.Varint(rest)
		if n <= 0 {
			return 0, nil, nil, fmt.Errorf("%w: unreadable message index element", ErrPermanent)
		}
		if v < 0 {
			return 0, nil, nil, fmt.Errorf("%w: negative message index element %d", ErrPermanent, v)
		}
		rest = rest[n:]
		index = append(index, int(v))
	}
	return schemaID, index, rest, nil
}
