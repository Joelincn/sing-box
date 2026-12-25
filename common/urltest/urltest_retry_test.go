package urltest

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/connectretry"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
)

type probeDialer struct {
	access   sync.Mutex
	attempts int
	tokens   []adapter.ConnectAttemptToken
	err      error
}

func (d *probeDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.access.Lock()
	defer d.access.Unlock()
	d.attempts++
	if token, loaded := adapter.ConnectAttemptTokenFromContext(ctx); loaded {
		d.tokens = append(d.tokens, token)
	}
	return nil, d.err
}

func (d *probeDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("not implemented")
}

func (d *probeDialer) attemptCount() int {
	d.access.Lock()
	defer d.access.Unlock()
	return d.attempts
}

func TestURLTestRetriesWithSharedToken(t *testing.T) {
	ctx := service.ContextWith[connectretry.Policy](context.Background(), connectretry.Policy{
		Enabled:     true,
		MaxAttempts: 3,
		Delays:      []time.Duration{0},
		Budget:      2 * time.Second,
	})
	dialer := &probeDialer{err: errors.New("simulated handshake reset")}
	_, err := URLTest(ctx, "http://127.0.0.1:1/", dialer)
	if err == nil {
		t.Fatal("expected error")
	}
	if attempts := dialer.attemptCount(); attempts != 3 {
		t.Fatalf("attempts = %d, expected 3", attempts)
	}
	if len(dialer.tokens) != 3 {
		t.Fatalf("expected a token on every attempt, got %d", len(dialer.tokens))
	}
	for _, token := range dialer.tokens {
		if token != dialer.tokens[0] {
			t.Fatalf("probe retries must share one token, got %v", dialer.tokens)
		}
	}
}

func TestURLTestWithoutPolicyRunsOnce(t *testing.T) {
	dialer := &probeDialer{err: errors.New("simulated handshake reset")}
	_, err := URLTest(context.Background(), "http://127.0.0.1:1/", dialer)
	if err == nil {
		t.Fatal("expected error")
	}
	if attempts := dialer.attemptCount(); attempts != 1 {
		t.Fatalf("attempts = %d, expected 1", attempts)
	}
}

func TestURLTestStopsOnNonRetryableError(t *testing.T) {
	ctx := service.ContextWith[connectretry.Policy](context.Background(), connectretry.Policy{
		Enabled:     true,
		MaxAttempts: 3,
		Delays:      []time.Duration{0},
		Budget:      time.Second,
	})
	dialer := &probeDialer{err: errors.New("outbound not found")}
	_, err := URLTest(ctx, "http://127.0.0.1:1/", dialer)
	if err == nil {
		t.Fatal("expected error")
	}
	if attempts := dialer.attemptCount(); attempts != 1 {
		t.Fatalf("attempts = %d, expected 1", attempts)
	}
}

func TestURLTestAlwaysAttachesAttemptToken(t *testing.T) {
	dialer := &probeDialer{err: errors.New("dial failed")}
	_, err := URLTest(context.Background(), "http://127.0.0.1:1/", dialer)
	if err == nil {
		t.Fatal("expected error")
	}
	if len(dialer.tokens) != 1 {
		t.Fatalf("expected one probe attempt with token, got %d", len(dialer.tokens))
	}
}
