package group

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/outboundquality"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func recordQualityMbps(manager *outboundquality.Manager, tag string, mbps float64, count int) {
	for i := 0; i < count; i++ {
		bytes := uint64(mbps * 1e6 * 10 / 8)
		manager.Record(tag, bytes, 10*time.Second)
	}
}

func newTestQualityFilter(manager *outboundquality.Manager) *qualityFilter {
	return &qualityFilter{
		manager:           manager,
		minGoodputMbps:    5,
		relativeFloor:     0.35,
		window:            10 * time.Minute,
		minSamples:        3,
		minSampleBytes:    512 * 1024,
		minSampleDuration: 2 * time.Second,
	}
}

func TestQualityFilterDegradedSet(t *testing.T) {
	manager := outboundquality.NewManager()
	fast := &preMatchTestOutbound{tag: "fast"}
	slow := &preMatchTestOutbound{tag: "slow"}
	small := &preMatchTestOutbound{tag: "small"}
	unknown := &preMatchTestOutbound{tag: "unknown"}
	recordQualityMbps(manager, "fast", 20, 3)
	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "small", 20, 2) // below min_samples
	filter := newTestQualityFilter(manager)
	degraded := filter.degradedSet([]adapter.Outbound{fast, slow, small, unknown}, N.NetworkTCP)
	require.True(t, degraded["slow"])
	require.False(t, degraded["fast"])
	require.False(t, degraded["small"])
	require.False(t, degraded["unknown"])
}

func TestQualityFilterRelativeFloor(t *testing.T) {
	manager := outboundquality.NewManager()
	fastA := &preMatchTestOutbound{tag: "fast-a"}
	fastB := &preMatchTestOutbound{tag: "fast-b"}
	middle := &preMatchTestOutbound{tag: "middle"}
	recordQualityMbps(manager, "fast-a", 40, 3)
	recordQualityMbps(manager, "fast-b", 40, 3)
	recordQualityMbps(manager, "middle", 10, 3)
	filter := newTestQualityFilter(manager)
	filter.minGoodputMbps = 0 // only relative rule: group median 40, 10 < 14
	degraded := filter.degradedSet([]adapter.Outbound{fastA, fastB, middle}, N.NetworkTCP)
	require.True(t, degraded["middle"])
	require.False(t, degraded["fast-a"])
	require.False(t, degraded["fast-b"])
}

func TestLoadBalanceQualitySkipsDegradedThenRelaxes(t *testing.T) {
	manager := outboundquality.NewManager()
	first := &preMatchTestOutbound{tag: "first"}
	second := &preMatchTestOutbound{tag: "second"}
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("first", &adapter.URLTestHistory{Delay: 10})
	history.StoreURLTestHistory("second", &adapter.URLTestHistory{Delay: 10})
	group := &LoadBalanceGroup{
		outbounds: []adapter.Outbound{first, second},
		history:   history,
		quality:   newTestQualityFilter(manager),
	}
	recordQualityMbps(manager, "first", 1, 3)
	recordQualityMbps(manager, "second", 20, 3)
	strategy := strategyRoundRobin(group, "")
	for i := 0; i < 3; i++ {
		selected := strategy(&adapter.InboundContext{Network: N.NetworkTCP}, true, nil)
		require.Same(t, second, selected)
	}
	// All degraded: relaxed pass must still pick an alive member.
	allSlow := outboundquality.NewManager()
	recordQualityMbps(allSlow, "first", 1, 3)
	recordQualityMbps(allSlow, "second", 1, 3)
	group.quality = newTestQualityFilter(allSlow)
	degraded := group.quality.degradedSet(group.outbounds, N.NetworkTCP)
	require.True(t, degraded["first"])
	require.True(t, degraded["second"])
	selected := strategy(&adapter.InboundContext{Network: N.NetworkTCP}, true, nil)
	require.NotNil(t, selected)
}

func TestURLTestQualityKeepsFallbackOrder(t *testing.T) {
	manager := outboundquality.NewManager()
	first := &preMatchTestOutbound{tag: "first"}
	second := &preMatchTestOutbound{tag: "second"}
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("first", &adapter.URLTestHistory{Delay: 100})
	history.StoreURLTestHistory("second", &adapter.URLTestHistory{Delay: 200})
	group := &URLTestGroup{
		outbounds: []adapter.Outbound{first, second},
		history:   history,
		fallback:  URLTestFallback{enabled: true, maxDelay: 500},
		quality:   newTestQualityFilter(manager),
	}
	// Baseline: fallback order prefers the first member even if slower.
	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, first, selected)

	// First degraded: second is selected while preserving order.
	recordQualityMbps(manager, "first", 1, 3)
	recordQualityMbps(manager, "second", 20, 3)
	selected, ok = group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, second, selected)

	// Both degraded: quality relaxes and fallback order returns to normal.
	allSlow := outboundquality.NewManager()
	recordQualityMbps(allSlow, "first", 1, 3)
	recordQualityMbps(allSlow, "second", 1, 3)
	group.quality = newTestQualityFilter(allSlow)
	selected, ok = group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, first, selected)
}

func TestURLTestQualityUnknownMemberStaysEligible(t *testing.T) {
	manager := outboundquality.NewManager()
	knownSlow := &preMatchTestOutbound{tag: "known-slow"}
	unknown := &preMatchTestOutbound{tag: "unknown"}
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("known-slow", &adapter.URLTestHistory{Delay: 100})
	history.StoreURLTestHistory("unknown", &adapter.URLTestHistory{Delay: 200})
	group := &URLTestGroup{
		outbounds: []adapter.Outbound{knownSlow, unknown},
		history:   history,
		tolerance: 50,
		quality:   newTestQualityFilter(manager),
	}
	recordQualityMbps(manager, "known-slow", 1, 3)
	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, unknown, selected)
}

func TestURLTestQualityNonFallbackMinDelay(t *testing.T) {
	manager := outboundquality.NewManager()
	fastLowLatency := &preMatchTestOutbound{tag: "fast-low-latency"}
	other := &preMatchTestOutbound{tag: "other"}
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("fast-low-latency", &adapter.URLTestHistory{Delay: 10})
	history.StoreURLTestHistory("other", &adapter.URLTestHistory{Delay: 100})
	group := &URLTestGroup{
		outbounds: []adapter.Outbound{fastLowLatency, other},
		history:   history,
		quality:   newTestQualityFilter(manager),
	}
	recordQualityMbps(manager, "fast-low-latency", 1, 3)
	recordQualityMbps(manager, "other", 20, 3)
	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, other, selected)
}

func TestQualityFilterCacheRefreshesOnSampleAndMembers(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	recordQualityMbps(manager, "slow", 1, 2)
	filter := newTestQualityFilter(manager)
	require.False(t, filter.degradedSet([]adapter.Outbound{slow}, N.NetworkTCP)["slow"])
	recordQualityMbps(manager, "slow", 1, 1)
	require.True(t, filter.degradedSet([]adapter.Outbound{slow}, N.NetworkTCP)["slow"])
	// Member list changes must not reuse the previous cache blindly.
	fast := &preMatchTestOutbound{tag: "fast"}
	require.True(t, filter.degradedSet([]adapter.Outbound{slow, fast}, N.NetworkTCP)["slow"])
}

func TestQualityFilterCacheExpiresByTime(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	recordQualityMbps(manager, "slow", 1, 3)
	filter := newTestQualityFilter(manager)
	require.True(t, filter.degradedSet([]adapter.Outbound{slow}, N.NetworkTCP)["slow"])
	// Simulate a stale cache surviving after the window advanced: once the
	// TTL passed, the next selection must recompute from current samples.
	filter.access.Lock()
	filter.cacheExpiresAt = time.Now().Add(-time.Second)
	poisoned := map[string]bool{"slow": false}
	filter.cacheDegraded = poisoned
	filter.access.Unlock()
	require.True(t, filter.degradedSet([]adapter.Outbound{slow}, N.NetworkTCP)["slow"])
}

type qualityLogCapture struct {
	log.Logger
	access   sync.Mutex
	messages []string
}

func (l *qualityLogCapture) Debug(args ...any) {
	l.access.Lock()
	defer l.access.Unlock()
	l.messages = append(l.messages, fmt.Sprint(args...))
}

func (l *qualityLogCapture) lastMessage() string {
	l.access.Lock()
	defer l.access.Unlock()
	if len(l.messages) == 0 {
		return ""
	}
	return l.messages[len(l.messages)-1]
}

func TestURLTestQualityLogOnlyWhenEnabled(t *testing.T) {
	outbound := &preMatchTestOutbound{tag: "node-a"}
	plain := &qualityLogCapture{Logger: log.NewNOPFactory().Logger()}
	group := &URLTestGroup{logger: plain}
	loggerDebugSelected(group, N.NetworkTCP, outbound, false)
	message := plain.lastMessage()
	require.Contains(t, message, "urltest selected node-a")
	require.NotContains(t, message, "quality_pass")

	manager := outboundquality.NewManager()
	withQuality := &qualityLogCapture{Logger: log.NewNOPFactory().Logger()}
	group = &URLTestGroup{logger: withQuality, quality: newTestQualityFilter(manager)}
	loggerDebugSelected(group, N.NetworkTCP, outbound, true)
	message = withQuality.lastMessage()
	require.Contains(t, message, "quality_pass=true")
}

func TestQualityFilterSelectorUsesRealLeafSamples(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)
	filter := newTestQualityFilter(manager)
	selector := &Selector{}
	selector.selected.Store(adapter.Outbound(slow))
	degraded := filter.degradedSet([]adapter.Outbound{selector}, N.NetworkTCP)
	require.True(t, degraded["slow"])
	require.False(t, degraded["fast"])

	// Switching the selector to another real leaf must invalidate the cache.
	selector.selected.Store(adapter.Outbound(fast))
	degraded = filter.degradedSet([]adapter.Outbound{selector}, N.NetworkTCP)
	require.False(t, degraded["slow"])
	require.False(t, degraded["fast"])
}
