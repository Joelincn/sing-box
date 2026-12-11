package entryfailover

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
)

func newTestManager(t *testing.T, seeds ...string) *Manager {
	t.Helper()
	manager := New(context.Background(), nil, Policy{}, seeds, nil, func(ctx context.Context, domain string) ([]netip.Addr, error) {
		return nil, nil
	})
	if manager == nil {
		t.Fatal("manager not created")
	}
	t.Cleanup(func() { manager.Close() })
	return manager
}

func mustAddress(t *testing.T, value string) netip.Addr {
	t.Helper()
	address, err := netip.ParseAddr(value)
	if err != nil {
		t.Fatal(err)
	}
	return address
}

func TestSharedEntryPoolIsAdded(t *testing.T) {
	manager := newTestManager(t)
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	manager.Observe("19184.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("11473.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("60019.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("39411.cdn.digitaldashcloud.com", []netip.Addr{secondary})
	manager.Observe("56141.cdn.digitaldashcloud.com", []netip.Addr{secondary})
	manager.Observe("48696.cdn.digitaldashcloud.com", []netip.Addr{secondary})

	candidates := manager.Candidates("19184.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	if len(candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %v", candidates)
	}
	if candidates[0] != primary {
		t.Fatalf("expected resolved address first, got %v", candidates)
	}
	if candidates[1] != secondary {
		t.Fatalf("expected shared entry second, got %v", candidates)
	}

	otherZone := mustAddress(t, "203.0.113.7")
	candidates = manager.Candidates("node.example.net", []netip.Addr{otherZone})
	if len(candidates) != 1 || candidates[0] != otherZone {
		t.Fatalf("unexpected candidates for unrelated zone: %v", candidates)
	}
}

func TestPerNodeAddressesAreNotPooled(t *testing.T) {
	manager := newTestManager(t)
	for index := 0; index < 15; index++ {
		domain := "node" + string(rune('a'+index)) + ".cdnazuremicrosoft.com"
		manager.Observe(domain, []netip.Addr{netip.AddrFrom4([4]byte{38, 244, 0, byte(index)})})
	}
	// A single coincidental overlap must not turn the zone into a shared pool.
	shared := netip.AddrFrom4([4]byte{72, 249, 203, 227})
	manager.Observe("nodea.cdnazuremicrosoft.com", []netip.Addr{shared})
	manager.Observe("nodeb.cdnazuremicrosoft.com", []netip.Addr{shared})

	resolved := []netip.Addr{netip.AddrFrom4([4]byte{38, 244, 0, 1})}
	candidates := manager.Candidates("nodea.cdnazuremicrosoft.com", resolved)
	if len(candidates) != 1 || candidates[0] != resolved[0] {
		t.Fatalf("zone must not be pooled, got %v", candidates)
	}
}

func TestLargeZoneIsNotPooled(t *testing.T) {
	manager := newTestManager(t)
	addresses := make([]netip.Addr, 0, 9)
	for index := 1; index <= 9; index++ {
		addresses = append(addresses, netip.AddrFrom4([4]byte{10, 0, 0, byte(index)}))
	}
	for _, address := range addresses {
		manager.Observe("a.example.com", []netip.Addr{address})
		manager.Observe("b.example.com", []netip.Addr{address})
	}
	candidates := manager.Candidates("a.example.com", []netip.Addr{addresses[0]})
	if len(candidates) != 1 {
		t.Fatalf("oversized zone must not be pooled, got %v", candidates)
	}
}

func TestLastGoodIsPreferred(t *testing.T) {
	manager := newTestManager(t)
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	manager.Observe("19184.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("11473.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("60019.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	manager.Observe("39411.cdn.digitaldashcloud.com", []netip.Addr{secondary})
	manager.Observe("56141.cdn.digitaldashcloud.com", []netip.Addr{secondary})
	manager.Observe("48696.cdn.digitaldashcloud.com", []netip.Addr{secondary})
	manager.ReportSuccess("19184.sdwan.digitaldashcloud.com", secondary)

	candidates := manager.Candidates("19184.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	if len(candidates) < 2 || candidates[0] != secondary {
		t.Fatalf("expected last good entry first, got %v", candidates)
	}
}

func TestMaxCandidates(t *testing.T) {
	manager := New(context.Background(), nil, Policy{MaxCandidates: 2, MinSharedDomains: 2}, nil, nil, func(ctx context.Context, domain string) ([]netip.Addr, error) {
		return nil, nil
	})
	if manager == nil {
		t.Fatal("manager not created")
	}
	defer manager.Close()
	first := mustAddress(t, "10.0.0.1")
	second := mustAddress(t, "10.0.0.2")
	third := mustAddress(t, "10.0.0.3")
	manager.Observe("a.example.com", []netip.Addr{second})
	manager.Observe("b.example.com", []netip.Addr{second})
	manager.Observe("a.example.com", []netip.Addr{third})
	manager.Observe("c.example.com", []netip.Addr{third})
	candidates := manager.Candidates("a.example.com", []netip.Addr{first})
	if len(candidates) != 2 {
		t.Fatalf("expected candidates to be capped, got %v", candidates)
	}
}

func TestBaseZone(t *testing.T) {
	cases := map[string]string{
		"19184.sdwan.digitaldashcloud.com": "digitaldashcloud.com",
		"example.com":                      "example.com",
		"localhost":                        "localhost",
		"a.b.c.example.co.uk":              "co.uk",
	}
	for input, expected := range cases {
		if actual := baseZone(input); actual != expected {
			t.Fatalf("baseZone(%q) = %q, expected %q", input, actual, expected)
		}
	}
}

func TestPruneDropsStaleEntries(t *testing.T) {
	manager := New(context.Background(), nil, Policy{RefreshInterval: time.Millisecond}, []string{"a.example.com"}, nil, func(ctx context.Context, domain string) ([]netip.Addr, error) {
		return nil, nil
	})
	if manager == nil {
		t.Fatal("manager not created")
	}
	defer manager.Close()
	address := mustAddress(t, "10.0.0.1")
	manager.Observe("a.example.com", []netip.Addr{address})
	time.Sleep(5 * time.Millisecond)
	manager.prune()
	if candidates := manager.Candidates("a.example.com", []netip.Addr{address}); len(candidates) != 1 {
		t.Fatalf("expected resolved address to be kept, got %v", candidates)
	}
}

func TestTwoNodeZoneIsNotPooledByDefault(t *testing.T) {
	manager := newTestManager(t)
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	manager.Observe("a.sdwan.example.com", []netip.Addr{primary})
	manager.Observe("b.cdn.example.com", []netip.Addr{secondary})
	candidates := manager.Candidates("a.sdwan.example.com", []netip.Addr{primary})
	if len(candidates) != 1 {
		t.Fatalf("two-node zone must not be pooled by default, got %v", candidates)
	}
}

func TestExcludeZones(t *testing.T) {
	manager := New(context.Background(), nil, Policy{ExcludeZones: []string{"digitaldashcloud.com"}}, nil, nil, func(ctx context.Context, domain string) ([]netip.Addr, error) {
		return nil, nil
	})
	if manager == nil {
		t.Fatal("manager not created")
	}
	defer manager.Close()
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".sdwan.digitaldashcloud.com", []netip.Addr{primary})
	}
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".cdn.digitaldashcloud.com", []netip.Addr{secondary})
	}
	candidates := manager.Candidates("a.sdwan.digitaldashcloud.com", []netip.Addr{primary})
	if len(candidates) != 1 {
		t.Fatalf("excluded zone must not be pooled, got %v", candidates)
	}
}

// Providers rotate entry addresses; the freshest shared entries must be tried
// first so a stale address only costs one staggered attempt.
func TestSharedEntriesPreferredByRecency(t *testing.T) {
	manager := newTestManager(t)
	older := mustAddress(t, "10.0.0.1")
	newer := mustAddress(t, "10.0.0.2")
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".sdwan.example.com", []netip.Addr{older})
	}
	time.Sleep(5 * time.Millisecond)
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".cdn.example.com", []netip.Addr{newer})
	}
	candidates := manager.Candidates("a.sdwan.example.com", nil)
	if len(candidates) < 2 {
		t.Fatalf("expected shared candidates, got %v", candidates)
	}
	if candidates[0] != newer {
		t.Fatalf("expected freshest entry first, got %v", candidates)
	}
}

func TestEntryIsPinnedOnlyAfterConfirm(t *testing.T) {
	manager := newTestManager(t)
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".sdwan.digitaldashcloud.com", []netip.Addr{primary})
	}
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".cdn.digitaldashcloud.com", []netip.Addr{secondary})
	}
	domain := "a.sdwan.digitaldashcloud.com"
	token := adapter.ConnectAttemptToken(42)
	manager.RecordDial(token, domain, secondary)
	if candidates := manager.Candidates(domain, []netip.Addr{primary}); candidates[0] == secondary {
		t.Fatalf("entry must not be pinned before Confirm: %v", candidates)
	}
	manager.Confirm(token)
	if candidates := manager.Candidates(domain, []netip.Addr{primary}); candidates[0] != secondary {
		t.Fatalf("entry should be pinned after Confirm: %v", candidates)
	}
}

func TestDiscardDoesNotPin(t *testing.T) {
	manager := newTestManager(t)
	primary := mustAddress(t, "118.145.138.157")
	secondary := mustAddress(t, "194.77.76.17")
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".sdwan.digitaldashcloud.com", []netip.Addr{primary})
	}
	for _, suffix := range []string{"a", "b", "c"} {
		manager.Observe(suffix+".cdn.digitaldashcloud.com", []netip.Addr{secondary})
	}
	domain := "a.sdwan.digitaldashcloud.com"
	token := adapter.ConnectAttemptToken(7)
	manager.RecordDial(token, domain, secondary)
	manager.Discard(token)
	if candidates := manager.Candidates(domain, []netip.Addr{primary}); candidates[0] != primary {
		t.Fatalf("discarded entry must not be pinned: %v", candidates)
	}
}
