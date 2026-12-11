package dialer

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type latencyDialer struct {
	latencies map[netip.Addr]time.Duration
	access    sync.Mutex
	servers   []net.Conn
	closed    map[netip.Addr]bool
}

func newLatencyDialer(latencies map[netip.Addr]time.Duration) *latencyDialer {
	return &latencyDialer{
		latencies: latencies,
		closed:    make(map[netip.Addr]bool),
	}
}

func (d *latencyDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	latency := d.latencies[destination.Addr]
	timer := time.NewTimer(latency)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	client, server := net.Pipe()
	d.access.Lock()
	d.servers = append(d.servers, server)
	d.access.Unlock()
	return &trackedConn{Conn: client, address: destination.Addr, dialer: d}, nil
}

func (d *latencyDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, nil
}

func (d *latencyDialer) Close() {
	d.access.Lock()
	defer d.access.Unlock()
	for _, server := range d.servers {
		_ = server.Close()
	}
}

type trackedConn struct {
	net.Conn
	address netip.Addr
	dialer  *latencyDialer
}

func (c *trackedConn) Close() error {
	c.dialer.access.Lock()
	c.dialer.closed[c.address] = true
	c.dialer.access.Unlock()
	return c.Conn.Close()
}

func TestDialCandidateRacePrefersFastest(t *testing.T) {
	slow := netip.MustParseAddr("10.0.0.1")
	fast := netip.MustParseAddr("10.0.0.2")
	dialer := newLatencyDialer(map[netip.Addr]time.Duration{
		slow: 300 * time.Millisecond,
		fast: 10 * time.Millisecond,
	})
	defer dialer.Close()
	var winner netip.Addr
	startedAt := time.Now()
	conn, err := dialCandidateRace(
		context.Background(), dialer, "tcp",
		M.SocksaddrFrom(netip.Addr{}, 443),
		[]netip.Addr{slow, fast},
		30*time.Millisecond,
		func(address netip.Addr) { winner = address },
		nil,
	)
	elapsed := time.Since(startedAt)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if winner != fast {
		t.Fatalf("expected %v to win, got %v", fast, winner)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("race took too long: %v", elapsed)
	}
}

func TestDialCandidateRaceKeepsOrder(t *testing.T) {
	primary := netip.MustParseAddr("10.0.0.1")
	secondary := netip.MustParseAddr("10.0.0.2")
	dialer := newLatencyDialer(map[netip.Addr]time.Duration{
		primary:   5 * time.Millisecond,
		secondary: time.Millisecond,
	})
	defer dialer.Close()
	var winner netip.Addr
	conn, err := dialCandidateRace(
		context.Background(), dialer, "tcp",
		M.SocksaddrFrom(netip.Addr{}, 443),
		[]netip.Addr{primary, secondary},
		50*time.Millisecond,
		func(address netip.Addr) { winner = address },
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if winner != primary {
		t.Fatalf("expected the first entry to win, got %v", winner)
	}
}

func TestDialCandidateRaceAllFail(t *testing.T) {
	dialer := newLatencyDialer(map[netip.Addr]time.Duration{})
	defer dialer.Close()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := dialCandidateRace(
		cancelled, dialer, "tcp",
		M.SocksaddrFrom(netip.Addr{}, 443),
		[]netip.Addr{netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("10.0.0.2")},
		10*time.Millisecond,
		nil,
		nil,
	)
	if err == nil {
		t.Fatal("expected an error")
	}
}
