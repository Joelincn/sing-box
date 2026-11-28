package sudoku

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

// memConn is an append-only in-memory net.Conn: writes accumulate, reads
// consume from the front. It lets the codecs be tested without a socket.
type memConn struct {
	buf []byte
	off int
}

func (c *memConn) Write(p []byte) (int, error) { c.buf = append(c.buf, p...); return len(p), nil }

func (c *memConn) Read(p []byte) (int, error) {
	if c.off >= len(c.buf) {
		return 0, io.EOF
	}
	n := copy(p, c.buf[c.off:])
	c.off += n
	return n, nil
}

func (c *memConn) Close() error                     { return nil }
func (c *memConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *memConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *memConn) SetDeadline(time.Time) error      { return nil }
func (c *memConn) SetReadDeadline(time.Time) error  { return nil }
func (c *memConn) SetWriteDeadline(time.Time) error { return nil }

// TestDirectionalModesRoundTrip pins the wire format of every ascii mode we
// accept: the encoder must produce something the decoder (with the same
// table) turns back into the original bytes.
func TestDirectionalModesRoundTrip(t *testing.T) {
	payload := []byte("GET /generate_204 HTTP/1.1\r\nHost: www.gstatic.com\r\n\r\n")
	modes := []string{
		"prefer_entropy",
		"prefer_ascii",
		"up_entropy_down_ascii",
		"up_ascii_down_entropy",
	}

	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			table, err := NewTableWithCustom("test-key-for-roundtrip", mode, "")
			if err != nil {
				t.Fatalf("NewTableWithCustom: %v", err)
			}

			mem := &memConn{}
			writer := NewConn(mem, table, 0, 0, false)
			if _, err := writer.Write(payload); err != nil {
				t.Fatalf("write: %v", err)
			}

			reader := NewConn(mem, table, 0, 0, false)
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(reader, got); err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("roundtrip mismatch:\n got %q\nwant %q", got, payload)
			}
		})
	}
}

// TestPackedDownlinkRoundTrip covers the default (bandwidth-optimized) downlink
// path: the server writer's frames must decode through the packed reader.
func TestPackedDownlinkRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte("packed-downlink-payload."), 64)

	for _, mode := range []string{"prefer_entropy", "up_entropy_down_ascii", "up_ascii_down_entropy"} {
		t.Run(mode, func(t *testing.T) {
			table, err := NewTableWithCustom("test-key-for-roundtrip", mode, "")
			if err != nil {
				t.Fatalf("NewTableWithCustom: %v", err)
			}

			mem := &memConn{}
			writer, closers := NewServerDownlinkWriter(mem, table, 0, 0, false)
			if _, err := writer.Write(payload); err != nil {
				t.Fatalf("write: %v", err)
			}
			for _, closer := range closers {
				if err := closer(); err != nil {
					t.Fatalf("flush: %v", err)
				}
			}

			reader := NewPackedConn(mem, table, 0, 0)
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(reader, got); err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("roundtrip mismatch (got %d bytes, want %d)", len(got), len(payload))
			}
		})
	}
}

// TestOppositeDirectionTable documents the directional contract: entropy modes
// must hand a different table to the opposite direction, plain modes must not.
func TestOppositeDirectionTable(t *testing.T) {
	cases := []struct {
		mode string
		same bool
	}{
		{"prefer_entropy", true},
		{"prefer_ascii", true},
		{"up_entropy_down_ascii", false},
		{"up_ascii_down_entropy", false},
	}
	for _, c := range cases {
		table, err := NewTableWithCustom("directional-key", c.mode, "")
		if err != nil {
			t.Fatalf("%s: %v", c.mode, err)
		}
		opp := table.OppositeDirection()
		if opp == nil {
			t.Fatalf("%s: nil opposite table", c.mode)
		}
		if same := opp == table; same != c.same {
			t.Fatalf("%s: opposite same=%v, want %v", c.mode, same, c.same)
		}
		if opp.Hint() != table.Hint() {
			t.Fatalf("%s: hint changed across directions (%d vs %d)", c.mode, table.Hint(), opp.Hint())
		}
	}
}
