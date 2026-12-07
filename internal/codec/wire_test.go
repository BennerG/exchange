package codec

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
)

// goldenCases pin exact bytes from the Confluent wire format spec. Both
// directions use them, so a mistake would have to be made twice to hide.
var goldenCases = []struct {
	name    string
	id      uint32
	index   []int
	payload []byte
	want    []byte
}{
	{"Event at index 5", 1, []int{5}, []byte{0x0a, 0x01, 0x78},
		[]byte{0x00, 0, 0, 0, 1, 0x02, 0x0a, 0x0a, 0x01, 0x78}},
	{"index 0 uses the one byte shortcut", 258, []int{0}, nil,
		[]byte{0x00, 0, 0, 1, 2, 0x00}},
	{"nested path is a count then each index", 7, []int{1, 2}, nil,
		[]byte{0x00, 0, 0, 0, 7, 0x04, 0x02, 0x04}},
	{"index above 63 needs two varint bytes", 1, []int{100}, nil,
		[]byte{0x00, 0, 0, 0, 1, 0x02, 0xc8, 0x01}},
	{"empty payload still gets a header", 9, []int{5}, []byte{},
		[]byte{0x00, 0, 0, 0, 9, 0x02, 0x0a}},
}

// TestFrameGolden verifies frame produces the exact spec bytes.
func TestFrameGolden(t *testing.T) {
	for _, tt := range goldenCases {
		t.Run(tt.name, func(t *testing.T) {
			got := frame(tt.id, tt.index, tt.payload)
			if !bytes.Equal(got, tt.want) {
				t.Errorf("frame(%d, %v, %x) = %x, want %x", tt.id, tt.index, tt.payload, got, tt.want)
			}
		})
	}
}

// TestUnframeRoundTrip verifies unframe reads back every golden case.
func TestUnframeRoundTrip(t *testing.T) {
	for _, tt := range goldenCases {
		t.Run(tt.name, func(t *testing.T) {
			id, index, payload, err := unframe(tt.want)
			if err != nil {
				t.Fatalf("unframe(%x) error: %v", tt.want, err)
			}
			if id != tt.id {
				t.Errorf("schema ID = %d, want %d", id, tt.id)
			}
			if !slices.Equal(index, tt.index) {
				t.Errorf("index = %v, want %v", index, tt.index)
			}
			if !bytes.Equal(payload, tt.payload) {
				t.Errorf("payload = %x, want %x", payload, tt.payload)
			}
		})
	}
}

// TestUnframeRejectsMalformed verifies each parsing guard on its own, and
// that every failure is permanent since retrying the same bytes cannot help.
// wantMsg pins which guard rejected the bytes. Without it a case can slip past
// its own guard and be caught by a later one, so the table would still pass
// while the guard it names no longer works.
func TestUnframeRejectsMalformed(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		wantMsg string
	}{
		{"empty input", nil, "header needs"},
		{"shorter than the header", []byte{0x00, 0, 0, 0}, "header needs"},
		{"wrong magic byte", []byte{0x01, 0, 0, 0, 1, 0x02, 0x0a}, "unknown magic byte"},
		{"header only, index missing", []byte{0x00, 0, 0, 0, 1}, "unreadable message index count"},
		{"truncated count varint", []byte{0x00, 0, 0, 0, 1, 0x80}, "unreadable message index count"},
		{"truncated index varint", []byte{0x00, 0, 0, 0, 1, 0x02, 0x80}, "unreadable message index element"},
		{"count larger than the bytes left", []byte{0x00, 0, 0, 0, 1, 0x06, 0x0a}, "exceeds the"},
		{"negative count", []byte{0x00, 0, 0, 0, 1, 0x01}, "negative message index count"},
		{"negative index", []byte{0x00, 0, 0, 0, 1, 0x02, 0x01}, "negative message index element"},
		{"huge count with no bytes left", []byte{0x00, 0, 0, 0, 1, 0x80, 0x80, 0x80, 0x80, 0x08}, "exceeds the"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, err := unframe(tt.data)
			if !errors.Is(err, ErrPermanent) {
				t.Fatalf("unframe(%x) error = %v, want ErrPermanent", tt.data, err)
			}
			if !strings.Contains(err.Error(), tt.wantMsg) {
				t.Errorf("unframe(%x) error = %q, want it to contain %q", tt.data, err, tt.wantMsg)
			}
		})
	}
}
