package route

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

// flakyDialer fails the first failures attempts, then returns a stub conn.
type flakyDialer struct {
	failures int
	attempts int
}

func (d *flakyDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.attempts++
	if d.attempts <= d.failures {
		return nil, errors.New("simulated handshake reset")
	}
	client, server := net.Pipe()
	_ = server.Close()
	return client, nil
}

func (d *flakyDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("not implemented")
}

func newTestConnectionManager(policy ConnectRetryPolicy) *ConnectionManager {
	return &ConnectionManager{
		logger:       logger.NOP(),
		connectRetry: policy.Normalized(),
	}
}

func TestConnectRetryRecovers(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      5 * time.Second,
	})
	dialer := &flakyDialer{failures: 2}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	conn, _, err := manager.dialTCPWithRetry(context.Background(), dialer, &metadata)
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if dialer.attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", dialer.attempts)
	}
	conn.Close()
}

func TestConnectRetryDisabled(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{})
	dialer := &flakyDialer{failures: 1}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	_, _, err := manager.dialTCPWithRetry(context.Background(), dialer, &metadata)
	if err == nil {
		t.Fatal("expected failure when retry is disabled")
	}
	if dialer.attempts != 1 {
		t.Fatalf("expected a single attempt, got %d", dialer.attempts)
	}
}

func TestConnectRetryBudget(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{
		Enabled:     true,
		MaxAttempts: 10,
		Delays:      []time.Duration{0},
		Budget:      150 * time.Millisecond,
	})
	// Every attempt is slow enough to exhaust the budget quickly.
	slow := &slowDialer{delay: 60 * time.Millisecond}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	start := time.Now()
	_, _, err := manager.dialTCPWithRetry(context.Background(), slow, &metadata)
	if err == nil {
		t.Fatal("expected failure")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("retry budget was not honored: took %v", time.Since(start))
	}
	if slow.attempts >= 10 {
		t.Fatalf("expected the budget to stop retries, got %d attempts", slow.attempts)
	}
}

func TestConnectRetryStopsOnCanceledContext(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{
		Enabled:     true,
		MaxAttempts: 5,
		Delays:      []time.Duration{time.Second},
		Budget:      10 * time.Second,
	})
	dialer := &flakyDialer{failures: 5}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := manager.dialTCPWithRetry(ctx, dialer, &metadata)
	if err == nil {
		t.Fatal("expected failure")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("cancellation was not honored: %v", time.Since(start))
	}
	if dialer.attempts != 1 {
		t.Fatalf("expected no retry after cancellation, got %d attempts", dialer.attempts)
	}
}

type slowDialer struct {
	delay    time.Duration
	attempts int
}

func (d *slowDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.attempts++
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return nil, errors.New("simulated timeout")
}

func (d *slowDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("not implemented")
}

// tokenDialer records the connect attempt token seen by every attempt.
type tokenDialer struct {
	failures int
	attempts int
	tokens   []adapter.ConnectAttemptToken
	loaded   []bool
}

func (d *tokenDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.attempts++
	token, loaded := adapter.ConnectAttemptTokenFromContext(ctx)
	d.tokens = append(d.tokens, token)
	d.loaded = append(d.loaded, loaded)
	if d.attempts <= d.failures {
		return nil, errors.New("simulated handshake reset")
	}
	client, server := net.Pipe()
	_ = server.Close()
	return client, nil
}

func (d *tokenDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("not implemented")
}

func TestConnectRetrySharesAttemptToken(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      5 * time.Second,
	})
	dialer := &tokenDialer{failures: 2}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	ctx := adapter.WithConnectAttemptToken(context.Background(), 42)
	conn, _, err := manager.dialTCPWithRetry(ctx, dialer, &metadata)
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	defer conn.Close()
	if dialer.attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", dialer.attempts)
	}
	for i, token := range dialer.tokens {
		if !dialer.loaded[i] {
			t.Fatalf("attempt %d lost the connect attempt token", i+1)
		}
		if token != 42 {
			t.Fatalf("attempt %d used token %d, want 42", i+1, token)
		}
	}
}

func TestConnectRetryBudgetBoundsFirstAttempt(t *testing.T) {
	manager := newTestConnectionManager(ConnectRetryPolicy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      120 * time.Millisecond,
	})
	slow := &slowDialer{delay: time.Second}
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr("example.com:443")}
	start := time.Now()
	_, _, err := manager.dialTCPWithRetry(context.Background(), slow, &metadata)
	if err == nil {
		t.Fatal("expected failure")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("retry budget did not bound first attempt: %v", elapsed)
	}
}
