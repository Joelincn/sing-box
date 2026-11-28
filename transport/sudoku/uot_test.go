package sudoku

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestUoTFrameLayout(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteDatagram(&buf, "example.com:53", []byte{0xaa, 0xbb}); err != nil {
		t.Fatalf("WriteDatagram: %v", err)
	}

	frame := buf.Bytes()
	addrLen := int(binary.BigEndian.Uint16(frame[:2]))
	payloadLen := int(binary.BigEndian.Uint16(frame[2:4]))
	if addrLen != 1+1+len("example.com")+2 {
		t.Fatalf("unexpected address length: %d", addrLen)
	}
	if payloadLen != 2 {
		t.Fatalf("unexpected payload length: %d", payloadLen)
	}
	if total := 4 + addrLen + payloadLen; total != len(frame) {
		t.Fatalf("frame size mismatch: header says %d, got %d", total, len(frame))
	}

	r := NewUoTReader(bytes.NewReader(frame))
	addr, payload, err := r.ReadDatagram()
	if err != nil {
		t.Fatalf("ReadDatagram: %v", err)
	}
	if addr != "example.com:53" {
		t.Fatalf("unexpected address: %q", addr)
	}
	if !bytes.Equal(payload, []byte{0xaa, 0xbb}) {
		t.Fatalf("unexpected payload: %x", payload)
	}
}

func TestUoTFrameRoundTripMultiple(t *testing.T) {
	var buf bytes.Buffer
	frames := []struct {
		addr    string
		payload []byte
	}{
		{"1.2.3.4:53", []byte("first")},
		{"[2001:db8::1]:443", []byte("second")},
		{"example.org:8080", []byte("third")},
	}
	for _, f := range frames {
		if err := WriteDatagram(&buf, f.addr, f.payload); err != nil {
			t.Fatalf("WriteDatagram(%s): %v", f.addr, err)
		}
	}

	r := NewUoTReader(bytes.NewReader(buf.Bytes()))
	for _, want := range frames {
		addr, payload, err := r.ReadDatagram()
		if err != nil {
			t.Fatalf("ReadDatagram: %v", err)
		}
		if addr != want.addr {
			t.Fatalf("address: got %q want %q", addr, want.addr)
		}
		if !bytes.Equal(payload, want.payload) {
			t.Fatalf("payload: got %x want %x", payload, want.payload)
		}
	}
	if _, _, err := r.ReadDatagram(); err == nil {
		t.Fatal("expected EOF after last frame")
	}
}

// paddedAddressFrame mirrors what a peer may send: the address length may be
// larger than the encoded address, with the remainder discarded.
func TestUoTReaderDiscardsAddressPadding(t *testing.T) {
	addr, err := EncodeAddress("1.2.3.4:53")
	if err != nil {
		t.Fatalf("EncodeAddress: %v", err)
	}
	payload := []byte("hello")
	frame := make([]byte, 4+len(addr)+3+len(payload))
	binary.BigEndian.PutUint16(frame[:2], uint16(len(addr)+3))
	binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
	copy(frame[4:], addr)
	copy(frame[4+len(addr):], []byte{0, 0, 0})
	copy(frame[4+len(addr)+3:], payload)

	r := NewUoTReader(bytes.NewReader(frame))
	gotAddr, gotPayload, err := r.ReadDatagram()
	if err != nil {
		t.Fatalf("ReadDatagram: %v", err)
	}
	if gotAddr != "1.2.3.4:53" {
		t.Fatalf("address: got %q", gotAddr)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Fatalf("payload: got %x", gotPayload)
	}
}
