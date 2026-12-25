package sudoku

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestClientHandshakeHonorsConfigTimeoutAndCancellation(t *testing.T) {
	tables, err := NewTablesWithCustomPatterns("test-key", "prefer_ascii", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Key = "test-key"
	cfg.Table = tables[0]
	cfg.HandshakeTimeoutSeconds = 1

	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()
	start := time.Now()
	_, err = ClientHandshakeWithContext(context.Background(), clientConn, cfg, ClientHandshakeOptions{})
	if err == nil {
		t.Fatal("expected handshake timeout error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("handshake timeout was not honored: %v", elapsed)
	}

	clientConn, serverConn = net.Pipe()
	defer serverConn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	cfg.HandshakeTimeoutSeconds = 30
	start = time.Now()
	_, err = ClientHandshakeWithContext(ctx, clientConn, cfg, ClientHandshakeOptions{})
	if err == nil {
		t.Fatal("expected canceled handshake error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("handshake cancellation was not honored: %v", elapsed)
	}
}
