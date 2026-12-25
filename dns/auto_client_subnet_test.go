package dns

import (
	"context"
	"encoding/binary"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"

	mDNS "github.com/miekg/dns"
)

func TestParseEchoAddress(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		wantIPv6  bool
		want      string
		wantFound bool
	}{
		{"plain v4", "14.219.91.197\n", false, "14.219.91.197", true},
		{"ipip v4 text", "当前 IP：14.219.91.197  来自于：中国 广东 广州 电信", false, "14.219.91.197", true},
		{"ipip v6 text", "当前 IP：240e:3bc:64:f40::1  来自于：中国 广东 广州 电信", true, "240e:3bc:64:f40::1", true},
		{"labeled v6", "IPv6:240e:3bc:64:f40::1", true, "240e:3bc:64:f40::1", true},
		{"labeled v4", "IPv4:14.219.91.197", false, "14.219.91.197", true},
		{"json v4", `{"ip":"14.219.91.197"}`, false, "14.219.91.197", true},
		{"fakeip rejected", "198.18.0.5", false, "", false},
		{"private rejected", "192.168.1.1", false, "", false},
		{"cgnat rejected", "100.64.1.2", false, "", false},
		{"ula rejected", "fd00::1", true, "", false},
		{"wrong family", "14.219.91.197", true, "", false},
		{"no address", "not an ip response", false, "", false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			address, ok := parseEchoAddress(testCase.body, testCase.wantIPv6)
			if ok != testCase.wantFound {
				t.Fatalf("found = %v, expected %v (address=%v)", ok, testCase.wantFound, address)
			}
			if ok && address.String() != testCase.want {
				t.Fatalf("address = %v, expected %v", address, testCase.want)
			}
		})
	}
}

func TestAutoClientSubnetDefaults(t *testing.T) {
	options, err := normalizeAutoClientSubnetOptions(&option.AutoClientSubnetOptions{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if options.ipv4Bits != 24 || options.ipv6Bits != 56 {
		t.Fatalf("unexpected prefix bits: %d/%d", options.ipv4Bits, options.ipv6Bits)
	}
	if options.refreshInterval != 60*time.Minute || options.startupWait != 3*time.Second || options.timeout != 3*time.Second {
		t.Fatalf("unexpected timing: %v/%v/%v", options.refreshInterval, options.startupWait, options.timeout)
	}
	if !options.useInterfaceFallback {
		t.Fatal("interface fallback should be enabled by default")
	}
	if !options.syncDNSStrategy {
		t.Fatal("DNS strategy sync should be enabled by default")
	}
	if len(options.providers) == 0 || len(options.stunServers) == 0 || len(options.bootstrapDNS) == 0 {
		t.Fatal("default probe sources should be populated")
	}
	disabled := false
	options, err = normalizeAutoClientSubnetOptions(&option.AutoClientSubnetOptions{Enabled: true, SyncDNSStrategy: &disabled})
	if err != nil {
		t.Fatal(err)
	}
	if options.syncDNSStrategy {
		t.Fatal("explicit sync_dns_strategy=false should disable DNS strategy sync")
	}
}

func TestAutoClientSubnetPrefixSelection(t *testing.T) {
	manager := &autoClientSubnetManager{}
	manager.state.Store(&autoClientSubnetState{
		v4: netip.MustParsePrefix("14.219.91.0/24"),
		v6: netip.MustParsePrefix("240e:3bc:64:f00::/56"),
	})
	v4Message := &mDNS.Msg{Question: []mDNS.Question{{Qtype: mDNS.TypeA}}}
	if prefix := manager.prefixForMessage(v4Message); prefix.String() != "14.219.91.0/24" {
		t.Fatalf("A query prefix = %v", prefix)
	}
	v6Message := &mDNS.Msg{Question: []mDNS.Question{{Qtype: mDNS.TypeAAAA}}}
	if prefix := manager.prefixForMessage(v6Message); prefix.String() != "240e:3bc:64:f00::/56" {
		t.Fatalf("AAAA query prefix = %v", prefix)
	}
	// Without an IPv6 prefix the IPv4 prefix is used for AAAA as well.
	manager.state.Store(&autoClientSubnetState{v4: netip.MustParsePrefix("14.219.91.0/24")})
	if prefix := manager.prefixForMessage(v6Message); prefix.String() != "14.219.91.0/24" {
		t.Fatalf("fallback prefix = %v", prefix)
	}
	// Without an IPv4 prefix the IPv6 prefix is used for A queries.
	manager.state.Store(&autoClientSubnetState{v6: netip.MustParsePrefix("240e:3bc:64:f00::/56")})
	if prefix := manager.prefixForMessage(v4Message); prefix.String() != "240e:3bc:64:f00::/56" {
		t.Fatalf("fallback prefix = %v", prefix)
	}
	manager.state.Store(nil)
	if prefix := manager.prefixForMessage(v4Message); prefix.IsValid() {
		t.Fatalf("expected no prefix, got %v", prefix)
	}
}

func TestAutoClientSubnetCandidateAcceptance(t *testing.T) {
	current := netip.MustParsePrefix("14.219.91.0/24")
	other := netip.MustParsePrefix("14.219.92.0/24")
	var pending netip.Prefix
	if next, accepted := acceptAutoClientSubnetCandidate(current, current, 1, &pending); accepted || next != current {
		t.Fatalf("same prefix should not be accepted as change: %v %v", next, accepted)
	}
	// A single voting source is held as pending first, then confirmed.
	if next, accepted := acceptAutoClientSubnetCandidate(current, other, 1, &pending); accepted || next != current {
		t.Fatalf("single vote should be pending: %v %v", next, accepted)
	}
	if next, accepted := acceptAutoClientSubnetCandidate(current, other, 1, &pending); !accepted || next != other {
		t.Fatalf("pending candidate should be confirmed on second cycle: %v %v", next, accepted)
	}
	// Two agreeing sources are accepted immediately.
	if next, accepted := acceptAutoClientSubnetCandidate(current, other, 2, &pending); !accepted || next != other {
		t.Fatalf("two votes should be accepted immediately: %v %v", next, accepted)
	}
}

func TestParseSTUNMappedAddress(t *testing.T) {
	var transactionID [12]byte
	for index := range transactionID {
		transactionID[index] = byte(index + 1)
	}
	const magic = uint32(0x2112A442)
	const port = 51688
	response := make([]byte, 20+4+8)
	binary.BigEndian.PutUint16(response[0:2], 0x0101)
	binary.BigEndian.PutUint16(response[2:4], 12)
	binary.BigEndian.PutUint32(response[4:8], magic)
	copy(response[8:20], transactionID[:])
	binary.BigEndian.PutUint16(response[20:22], 0x0020)
	binary.BigEndian.PutUint16(response[22:24], 8)
	response[24] = 0
	response[25] = 0x01
	binary.BigEndian.PutUint16(response[26:28], uint16(port)^0x2112)
	address := netip.MustParseAddr("14.219.91.197").As4()
	response[28] = address[0] ^ 0x21
	response[29] = address[1] ^ 0x12
	response[30] = address[2] ^ 0xa4
	response[31] = address[3] ^ 0x42
	mapped, ok := parseSTUNMappedAddress(response, transactionID)
	if !ok || mapped != netip.MustParseAddr("14.219.91.197") {
		t.Fatalf("mapped = %v, ok = %v", mapped, ok)
	}
	response[4] ^= 0xff
	if _, ok := parseSTUNMappedAddress(response, transactionID); ok {
		t.Fatal("corrupted response should not parse")
	}
}

func TestParseBootstrapAndStunServer(t *testing.T) {
	bootstrap, err := parseBootstrapServer("223.5.5.5")
	if err != nil || bootstrap.String() != "223.5.5.5:53" {
		t.Fatalf("bootstrap = %v, err = %v", bootstrap, err)
	}
	bootstrap, err = parseBootstrapServer("119.29.29.29:5353")
	if err != nil || bootstrap.String() != "119.29.29.29:5353" {
		t.Fatalf("bootstrap = %v, err = %v", bootstrap, err)
	}
	if _, err = parseBootstrapServer("dns.example.com"); err == nil {
		t.Fatal("bootstrap DNS hostname should be rejected")
	}
	stun, err := parseStunServerAddress("stun.example.com")
	if err != nil || stun.host != "stun.example.com" || stun.port != 3478 {
		t.Fatalf("stun = %v, err = %v", stun, err)
	}
	stun, err = parseStunServerAddress("stun.example.com:19302")
	if err != nil || stun.port != 19302 {
		t.Fatalf("stun = %v, err = %v", stun, err)
	}
}

func TestClientResolveClientSubnetPriority(t *testing.T) {
	manager := &autoClientSubnetManager{}
	manager.state.Store(&autoClientSubnetState{v4: netip.MustParsePrefix("14.219.91.0/24")})
	client := &Client{autoClientSubnet: manager}
	message := &mDNS.Msg{Question: []mDNS.Question{{Qtype: mDNS.TypeA}}}
	if prefix := client.resolveClientSubnet(message, adapter.DNSQueryOptions{}); prefix.String() != "14.219.91.0/24" {
		t.Fatalf("auto prefix = %v", prefix)
	}
	static := netip.MustParsePrefix("1.2.3.0/24")
	options := adapter.DNSQueryOptions{}
	options.ClientSubnet = static
	if prefix := client.resolveClientSubnet(message, options); prefix != static {
		t.Fatalf("explicit rule subnet should win: %v", prefix)
	}
	options = adapter.DNSQueryOptions{}
	options.RemoveClientSubnet = true
	if prefix := client.resolveClientSubnet(message, options); prefix.IsValid() {
		t.Fatalf("remove_client_subnet should win: %v", prefix)
	}
}

func TestAutoClientSubnetStartupWait(t *testing.T) {
	manager := &autoClientSubnetManager{
		options:     autoClientSubnetOptions{startupWait: 40 * time.Millisecond},
		initialDone: make(chan struct{}),
	}
	options := adapter.DNSQueryOptions{}
	if !manager.needsInitialWait(options) {
		t.Fatal("should wait before the initial probe completes")
	}
	startedAt := time.Now()
	manager.waitInitial(context.Background())
	elapsed := time.Since(startedAt)
	if elapsed < 30*time.Millisecond || elapsed > time.Second {
		t.Fatalf("startup wait elapsed = %v", elapsed)
	}
	manager.markInitialDone()
	if manager.needsInitialWait(options) {
		t.Fatal("should not wait after the initial probe completes")
	}
	startedAt = time.Now()
	manager.waitInitial(context.Background())
	if time.Since(startedAt) > 10*time.Millisecond {
		t.Fatal("waitInitial should return immediately once done")
	}
	// Explicit rule values do not wait for auto detection.
	if manager.needsInitialWait(adapter.DNSQueryOptions{RemoveClientSubnet: true}) {
		t.Fatal("remove_client_subnet should not wait")
	}
	if manager.needsInitialWait(adapter.DNSQueryOptions{ClientSubnet: netip.MustParsePrefix("1.2.3.0/24")}) {
		t.Fatal("explicit client_subnet should not wait")
	}
}

func TestAutoClientSubnetDomainStrategy(t *testing.T) {
	cases := []struct {
		name     string
		hasIPv4  bool
		hasIPv6  bool
		expected C.DomainStrategy
	}{
		{"dual stack", true, true, C.DomainStrategyPreferIPv6},
		{"ipv4 only", true, false, C.DomainStrategyIPv4Only},
		{"ipv6 only", false, true, C.DomainStrategyIPv6Only},
		{"no detection", false, false, C.DomainStrategyAsIS},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if strategy := autoClientSubnetDomainStrategy(testCase.hasIPv4, testCase.hasIPv6); strategy != testCase.expected {
				t.Fatalf("strategy = %d, expected %d", strategy, testCase.expected)
			}
		})
	}
}

func TestAutoClientSubnetSyncDNSStrategy(t *testing.T) {
	newManager := func(sync bool, calls *int) *autoClientSubnetManager {
		manager := &autoClientSubnetManager{
			logger: log.NewNOPFactory().Logger(),
			options: autoClientSubnetOptions{
				ipv4Bits:        24,
				ipv6Bits:        56,
				syncDNSStrategy: sync,
			},
			onStateChange: func(netip.Prefix, netip.Prefix) {
				*calls++
			},
		}
		return manager
	}
	disabledCalls := 0
	disabledManager := newManager(false, &disabledCalls)
	disabledManager.applyProbe(autoClientSubnetProbe{
		address: netip.MustParseAddr("220.198.216.194"),
		votes:   2,
		source:  "test",
		ok:      true,
	}, autoClientSubnetProbe{})
	if disabledCalls != 0 {
		t.Fatalf("sync_dns_strategy=false should not invoke strategy callback, calls = %d", disabledCalls)
	}
	if disabledManager.state.Load() == nil {
		t.Fatal("ECS state should still be updated when strategy sync is disabled")
	}
	enabledCalls := 0
	enabledManager := newManager(true, &enabledCalls)
	enabledManager.applyProbe(autoClientSubnetProbe{
		address: netip.MustParseAddr("220.198.216.194"),
		votes:   2,
		source:  "test",
		ok:      true,
	}, autoClientSubnetProbe{})
	if enabledCalls != 1 {
		t.Fatalf("sync_dns_strategy=true should invoke strategy callback once, calls = %d", enabledCalls)
	}
}

func TestRouterApplyAutoClientSubnetStrategy(t *testing.T) {
	router := &Router{logger: log.NewNOPFactory().NewLogger("dns")}
	router.defaultDomainStrategy.Store(uint32(C.DomainStrategyPreferIPv4))
	v4 := netip.MustParsePrefix("220.198.216.0/24")
	v6 := netip.MustParsePrefix("2408:8256:b8b::/56")
	router.applyAutoClientSubnetStrategy(v4, v6)
	if strategy := router.effectiveDomainStrategy(); strategy != C.DomainStrategyPreferIPv6 {
		t.Fatalf("dual stack strategy = %d", strategy)
	}
	router.applyAutoClientSubnetStrategy(v4, netip.Prefix{})
	if strategy := router.effectiveDomainStrategy(); strategy != C.DomainStrategyIPv4Only {
		t.Fatalf("ipv4-only strategy = %d", strategy)
	}
	router.applyAutoClientSubnetStrategy(netip.Prefix{}, v6)
	if strategy := router.effectiveDomainStrategy(); strategy != C.DomainStrategyIPv6Only {
		t.Fatalf("ipv6-only strategy = %d", strategy)
	}
	router.applyAutoClientSubnetStrategy(netip.Prefix{}, netip.Prefix{})
	if strategy := router.effectiveDomainStrategy(); strategy != C.DomainStrategyIPv6Only {
		t.Fatalf("empty detection should keep previous strategy = %d", strategy)
	}
}

func TestAutoClientSubnetBypassWarning(t *testing.T) {
	if warning := autoClientSubnetBypassWarning(true, adapter.NetworkOptions{}, 0, true, true); warning != "" {
		t.Fatalf("unexpected warning on android with auto detect and platform control: %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(false, adapter.NetworkOptions{}, 0, true, true); !strings.Contains(warning, "route.auto_detect_interface") {
		t.Fatalf("expected auto_detect_interface hint, got %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(true, adapter.NetworkOptions{}, 0, true, false); !strings.Contains(warning, "AutoDetectInterfaceControl") {
		t.Fatalf("expected platform capability hint, got %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(false, adapter.NetworkOptions{RoutingMark: 7894}, 0, false, false); warning != "" {
		t.Fatalf("routing mark should suppress warning, got %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(false, adapter.NetworkOptions{BindInterface: "eth0"}, 0, false, false); warning != "" {
		t.Fatalf("bind interface should suppress warning, got %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(false, adapter.NetworkOptions{}, 0x1234, false, false); warning != "" {
		t.Fatalf("auto redirect mark should suppress warning, got %q", warning)
	}
	if warning := autoClientSubnetBypassWarning(false, adapter.NetworkOptions{}, 0, false, false); !strings.Contains(warning, "no direct-route bypass") {
		t.Fatalf("expected no bypass warning, got %q", warning)
	}
}

func TestClientCacheKeyUsesAutoClientSubnet(t *testing.T) {
	manager := &autoClientSubnetManager{}
	manager.state.Store(&autoClientSubnetState{v4: netip.MustParsePrefix("14.219.91.0/24")})
	client := &Client{autoClientSubnet: manager}
	transport := &fakeDNSTransport{tag: "t"}
	message := &mDNS.Msg{Question: []mDNS.Question{{Name: "example.", Qtype: mDNS.TypeA}}}
	key := client.newCacheKey(transport, message.Question[0], message, adapter.DNSQueryOptions{})
	if key.clientSubnet != netip.MustParsePrefix("14.219.91.0/24") {
		t.Fatalf("cache key subnet = %v", key.clientSubnet)
	}
	prepared := client.prepareExchangeMessage(message.Copy(), adapter.DNSQueryOptions{})
	preparedKey := client.newCacheKey(transport, prepared.Question[0], prepared, adapter.DNSQueryOptions{})
	if preparedKey != key {
		t.Fatalf("cache key mismatch: raw=%v prepared=%v", key, preparedKey)
	}
}

func TestClientLookupDoesNotServePreECSCacheAfterDetection(t *testing.T) {
	manager := &autoClientSubnetManager{}
	client := NewClient(ClientOptions{
		Context:          context.Background(),
		autoClientSubnet: manager,
	})
	transport := &fakeDNSTransport{tag: "t", address: netip.MustParseAddr("192.0.2.1")}
	options := adapter.DNSQueryOptions{Strategy: C.DomainStrategyIPv4Only}
	addresses, err := client.Lookup(context.Background(), transport, "example.com", options, nil)
	if err != nil || len(addresses) == 0 || addresses[0] != netip.MustParseAddr("192.0.2.1") {
		t.Fatalf("pre-ECS lookup = %v, err = %v", addresses, err)
	}
	if transport.queryCount.Load() != 1 {
		t.Fatalf("pre-ECS queries = %d, want 1", transport.queryCount.Load())
	}
	// Once auto ECS is detected, the cached pre-ECS response must not be
	// served under the old key.
	manager.state.Store(&autoClientSubnetState{v4: netip.MustParsePrefix("14.219.91.0/24")})
	transport.address = netip.MustParseAddr("192.0.2.2")
	transport.queryCount.Store(0)
	addresses, err = client.Lookup(context.Background(), transport, "example.com", options, nil)
	if err != nil || len(addresses) == 0 || addresses[0] != netip.MustParseAddr("192.0.2.2") {
		t.Fatalf("post-ECS lookup = %v, err = %v", addresses, err)
	}
	if transport.queryCount.Load() != 1 {
		t.Fatalf("post-ECS queries = %d, want 1", transport.queryCount.Load())
	}
}
