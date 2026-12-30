package group

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/outboundquality"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

func newLoadBalanceQualityInterruptTestGroup(manager *outboundquality.Manager, members []adapter.Outbound) *LoadBalanceGroup {
	history := urltest.NewHistoryStorage()
	for i, member := range members {
		history.StoreURLTestHistory(RealTag(member, N.NetworkTCP), &adapter.URLTestHistory{
			Time:  time.Now(),
			Delay: uint16(100 + i*100),
		})
	}
	group := &LoadBalanceGroup{
		ctx:                context.Background(),
		tag:                "lb-quality-interrupt",
		logger:             log.NewNOPFactory().Logger(),
		outbounds:          members,
		history:            history,
		close:              make(chan struct{}),
		quality:            newTestQualityFilter(manager),
		qualityInterrupted: make(map[string]bool),
		trackedConns:       make(map[string]map[io.Closer]struct{}),
		failures:           make(map[string]int),
		excluded:           make(map[string]bool),
		failureTokens:      make(map[string]map[adapter.ConnectAttemptToken]struct{}),
		notifyTokens:       make(map[adapter.ConnectAttemptToken]struct{}),
		windowStart:        time.Now(),
	}
	group.quality.interruptDegradedConnections = true
	group.strategyFn = strategyRoundRobin(group, "")
	return group
}

func TestLoadBalanceTrackingCombinesHealthAndQuality(t *testing.T) {
	manager := outboundquality.NewManager()
	member := &preMatchTestOutbound{tag: "leaf"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{member})
	require.True(t, group.trackingEnabled())

	group.quality.interruptDegradedConnections = false
	require.False(t, group.trackingEnabled())

	group.excludeThreshold = 1
	group.interruptExistConns = true
	require.True(t, group.trackingEnabled())
	group.interruptExistConns = false
	require.False(t, group.trackingEnabled())
}

func TestLoadBalanceQualityInterruptsNewlyDegradedMemberConnections(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	t.Cleanup(func() { _ = group.Close() })

	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	slowConn := &testCountingCloser{}
	fastConn := &testCountingCloser{}
	detachSlow := group.trackMemberConnection(slow, metadata, slowConn)
	detachFast := group.trackMemberConnection(fast, metadata, fastConn)
	require.NotNil(t, detachSlow)
	require.NotNil(t, detachFast)
	t.Cleanup(func() {
		detachSlow()
		detachFast()
	})

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected := group.strategyFn(metadata, true, nil)
	require.Same(t, fast, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
	require.False(t, fastConn.closed.Load())

	// A repeated evaluation during the same degradation episode must not keep
	// interrupting connections that are only established after the transition.
	slowConnSecond := &testCountingCloser{}
	detachSecond := group.trackMemberConnection(slow, metadata, slowConnSecond)
	require.NotNil(t, detachSecond)
	t.Cleanup(detachSecond)
	_ = group.strategyFn(metadata, true, nil)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConnSecond.closed.Load())

	// Recovery clears the episode; a later degradation interrupts again.
	group.reconcileQualityInterrupts(group.loadOutbounds(), metadata, N.NetworkTCP, nil)
	slowConnThird := &testCountingCloser{}
	detachThird := group.trackMemberConnection(slow, metadata, slowConnThird)
	require.NotNil(t, detachThird)
	t.Cleanup(detachThird)
	group.reconcileQualityInterrupts(group.loadOutbounds(), metadata, N.NetworkTCP, map[string]bool{"slow": true})
	require.Eventually(t, slowConnThird.closed.Load, time.Second, 10*time.Millisecond)
}

func TestLoadBalanceQualityInterruptRespectsInterruptExclude(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	t.Cleanup(func() { _ = group.Close() })

	excluder, err := newInterruptExcluder(nil, []option.InterruptExcludeOptions{{
		Port: badoption.Listable[uint16]{443},
	}})
	require.NoError(t, err)
	group.interruptExcluder = excluder

	protectedMetadata := &adapter.InboundContext{
		Network:     N.NetworkTCP,
		Destination: M.ParseSocksaddr("example.com:443"),
	}
	normalMetadata := &adapter.InboundContext{
		Network:     N.NetworkTCP,
		Destination: M.ParseSocksaddr("example.com:80"),
	}
	protectedConn := &testCountingCloser{}
	normalConn := &testCountingCloser{}
	detachProtected := group.trackMemberConnection(slow, protectedMetadata, protectedConn)
	detachNormal := group.trackMemberConnection(slow, normalMetadata, normalConn)
	require.NotNil(t, detachProtected)
	require.NotNil(t, detachNormal)
	t.Cleanup(func() {
		detachProtected()
		detachNormal()
	})

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected := group.strategyFn(normalMetadata, true, nil)
	require.Same(t, fast, selected)
	require.Eventually(t, normalConn.closed.Load, time.Second, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.False(t, protectedConn.closed.Load())
}

func TestLoadBalanceQualityInterruptDisabled(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	t.Cleanup(func() { _ = group.Close() })
	group.quality.interruptDegradedConnections = false

	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, metadata, slowConn)
	require.Nil(t, detach)
	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected := group.strategyFn(metadata, true, nil)
	require.Same(t, fast, selected)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConn.closed.Load())
	require.Empty(t, group.trackedConns)
}

func TestLoadBalanceQualityDoesNotInterruptWhenAllMembersDegraded(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	backup := &preMatchTestOutbound{tag: "backup"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, backup})
	t.Cleanup(func() { _ = group.Close() })

	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, metadata, slowConn)
	require.NotNil(t, detach)
	t.Cleanup(detach)

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "backup", 1, 3)
	_ = group.strategyFn(metadata, true, nil)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConn.closed.Load())

	recordQualityMbps(manager, "backup", 20, 3)
	selected := group.strategyFn(metadata, true, nil)
	require.Same(t, backup, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
}

func TestLoadBalanceQualityInterruptCoexistsWithHealthExclude(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	t.Cleanup(func() { _ = group.Close() })
	group.excludeThreshold = 1
	group.interruptExistConns = false
	require.True(t, group.trackingEnabled())

	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, metadata, slowConn)
	require.NotNil(t, detach)
	t.Cleanup(detach)

	// Existing health exclusion keeps its own interrupt_exist_connections
	// policy: with it disabled, health exclusion alone must not cut the link.
	group.recordFailure("slow", errors.New("boom"))
	require.True(t, group.isExcluded("slow"))
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConn.closed.Load())

	// Quality degradation has its own default-on policy and still cuts the
	// now-excluded degraded member once a healthy alternative exists.
	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)
	selected := group.strategyFn(metadata, true, nil)
	require.Same(t, fast, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
}

func TestLoadBalanceQualitySampleListenerInterruptsWithoutSelection(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newLoadBalanceQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	t.Cleanup(func() { _ = group.Close() })
	group.qualityListenerID = group.quality.addListener(group.onQualitySample)

	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, metadata, slowConn)
	require.NotNil(t, detach)
	t.Cleanup(detach)

	recordQualityMbps(manager, "slow", 1, 3)
	require.Eventually(t, slowConn.closed.Load, 2*time.Second, 20*time.Millisecond)
}

func TestNewLoadBalanceParsesInterruptExcludeForQualityInterrupt(t *testing.T) {
	ctx := service.ContextWith[*outboundquality.Manager](context.Background(), outboundquality.NewManager())
	logger := log.NewNOPFactory().Logger()
	optionsWithExclude := func(quality *option.GroupQualityOptions) option.LoadBalanceOutboundOptions {
		return option.LoadBalanceOutboundOptions{
			Strategy:         StrategyRoundRobin,
			InterruptExclude: []option.InterruptExcludeOptions{{Port: badoption.Listable[uint16]{443}}},
			Quality:          quality,
		}
	}

	raw, err := NewLoadBalance(ctx, nil, logger, "lb", optionsWithExclude(&option.GroupQualityOptions{Enabled: true}))
	require.NoError(t, err)
	lb := raw.(*LoadBalance)
	excluder := lb.interruptExcluder
	require.NotNil(t, excluder)
	t.Cleanup(func() { _ = excluder.Close() })

	disabled := false
	raw, err = NewLoadBalance(ctx, nil, logger, "lb-disabled", optionsWithExclude(&option.GroupQualityOptions{
		Enabled:                      true,
		InterruptDegradedConnections: &disabled,
	}))
	require.NoError(t, err)
	lb = raw.(*LoadBalance)
	require.Nil(t, lb.interruptExcluder)

	raw, err = NewLoadBalance(ctx, nil, logger, "lb-no-quality", optionsWithExclude(nil))
	require.NoError(t, err)
	lb = raw.(*LoadBalance)
	require.Nil(t, lb.interruptExcluder)
}
