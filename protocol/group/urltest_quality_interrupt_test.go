package group

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/outboundquality"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

func newQualityInterruptTestGroup(manager *outboundquality.Manager, members []adapter.Outbound) *URLTestGroup {
	history := urltest.NewHistoryStorage()
	for i, member := range members {
		history.StoreURLTestHistory(member.Tag(), &adapter.URLTestHistory{Delay: uint16(100 + i*100)})
	}
	return &URLTestGroup{
		ctx:                context.Background(),
		logger:             log.NewNOPFactory().Logger(),
		outbounds:          members,
		history:            history,
		quality:            newTestQualityFilter(manager),
		qualityInterrupted: make(map[string]bool),
		trackedConns:       make(map[string]map[io.Closer]struct{}),
	}
}

func TestQualityFilterInterruptDegradedConnectionsDefaultAndDisable(t *testing.T) {
	ctx := service.ContextWith[*outboundquality.Manager](context.Background(), outboundquality.NewManager())

	filter := newQualityFilter(ctx, &option.GroupQualityOptions{Enabled: true})
	require.NotNil(t, filter)
	require.True(t, filter.interruptDegradedConnections)
	require.Equal(t, 30*time.Minute, filter.window)
	require.Equal(t, 7.0, filter.minGoodputMbps)

	disabled := false
	filter = newQualityFilter(ctx, &option.GroupQualityOptions{
		Enabled:                      true,
		InterruptDegradedConnections: &disabled,
	})
	require.NotNil(t, filter)
	require.False(t, filter.interruptDegradedConnections)

	enabled := true
	filter = newQualityFilter(ctx, &option.GroupQualityOptions{
		Enabled:                      true,
		InterruptDegradedConnections: &enabled,
	})
	require.NotNil(t, filter)
	require.True(t, filter.interruptDegradedConnections)
}

func TestURLTestQualityInterruptsNewlyDegradedMemberConnections(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	group.quality.interruptDegradedConnections = true

	slowConn := &testCountingCloser{}
	fastConn := &testCountingCloser{}
	detachSlow := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConn)
	detachFast := group.trackMemberConnection(fast, &adapter.InboundContext{Network: N.NetworkTCP}, fastConn)
	require.NotNil(t, detachSlow)
	require.NotNil(t, detachFast)
	t.Cleanup(func() {
		detachSlow()
		detachFast()
	})

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, fast, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
	require.False(t, fastConn.closed.Load())

	// A repeated evaluation during the same degradation episode must not keep
	// interrupting connections that are established after the transition.
	slowConnSecond := &testCountingCloser{}
	detachSecond := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConnSecond)
	require.NotNil(t, detachSecond)
	t.Cleanup(detachSecond)
	_, _ = group.Select(N.NetworkTCP)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConnSecond.closed.Load())

	// Recovery clears the episode; a later degradation interrupts again.
	group.reconcileQualityInterrupts(group.loadOutbounds(), N.NetworkTCP, nil)
	slowConnThird := &testCountingCloser{}
	detachThird := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConnThird)
	require.NotNil(t, detachThird)
	t.Cleanup(detachThird)
	group.reconcileQualityInterrupts(group.loadOutbounds(), N.NetworkTCP, map[string]bool{"slow": true})
	require.Eventually(t, slowConnThird.closed.Load, time.Second, 10*time.Millisecond)
}

func TestURLTestFallbackQualityInterruptsDegradedMemberConnections(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	group.fallback = URLTestFallback{enabled: true, maxDelay: 500}
	group.quality.interruptDegradedConnections = true

	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConn)
	require.NotNil(t, detach)
	t.Cleanup(detach)

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, fast, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
}

func TestURLTestQualityInterruptDisabled(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	fast := &preMatchTestOutbound{tag: "fast"}
	group := newQualityInterruptTestGroup(manager, []adapter.Outbound{slow, fast})
	group.quality.interruptDegradedConnections = false

	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConn)
	require.Nil(t, detach)
	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "fast", 20, 3)

	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, fast, selected)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConn.closed.Load())
	require.Empty(t, group.trackedConns)
}

func TestURLTestQualityDoesNotInterruptWhenAllMembersDegraded(t *testing.T) {
	manager := outboundquality.NewManager()
	slow := &preMatchTestOutbound{tag: "slow"}
	backup := &preMatchTestOutbound{tag: "backup"}
	group := newQualityInterruptTestGroup(manager, []adapter.Outbound{slow, backup})
	group.quality.interruptDegradedConnections = true

	slowConn := &testCountingCloser{}
	detach := group.trackMemberConnection(slow, &adapter.InboundContext{Network: N.NetworkTCP}, slowConn)
	require.NotNil(t, detach)
	t.Cleanup(detach)

	recordQualityMbps(manager, "slow", 1, 3)
	recordQualityMbps(manager, "backup", 1, 3)
	_, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	time.Sleep(50 * time.Millisecond)
	require.False(t, slowConn.closed.Load())

	// Once the backup recovers and becomes a healthy alternative, the
	// degraded member is now actually excluded and its connections are cut.
	recordQualityMbps(manager, "backup", 20, 3)
	selected, ok := group.Select(N.NetworkTCP)
	require.True(t, ok)
	require.Same(t, backup, selected)
	require.Eventually(t, slowConn.closed.Load, time.Second, 10*time.Millisecond)
}
