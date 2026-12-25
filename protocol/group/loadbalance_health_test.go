package group

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
	"github.com/sagernet/sing-box/log"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func newHealthTestGroup(history *urltest.HistoryStorage, members []adapter.Outbound) *LoadBalanceGroup {
	return &LoadBalanceGroup{
		ctx:              context.Background(),
		tag:              "health",
		logger:           log.NewNOPFactory().Logger(),
		interval:         3 * time.Minute,
		history:          history,
		excludeThreshold: 2,
		failures:         make(map[string]int),
		excluded:         make(map[string]bool),
		windowStart:      time.Now(),
		trackedConns:     make(map[string]map[io.Closer]struct{}),
		outbounds:        members,
	}
}

func TestLoadBalanceExcludeThreshold(t *testing.T) {
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("leaf", &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	group := newHealthTestGroup(history, []adapter.Outbound{&preMatchTestOutbound{tag: "leaf"}})
	require.True(t, group.isAvailable(&preMatchTestOutbound{tag: "leaf"}, N.NetworkTCP))
	group.recordFailure("leaf", errors.New("boom"))
	require.True(t, group.isAvailable(&preMatchTestOutbound{tag: "leaf"}, N.NetworkTCP))
	require.False(t, group.isExcluded("leaf"))
	group.recordFailure("leaf", errors.New("boom"))
	require.True(t, group.isExcluded("leaf"))
	require.False(t, group.isAvailable(&preMatchTestOutbound{tag: "leaf"}, N.NetworkTCP))
}

func TestLoadBalanceRecordFailureIgnoresCanceled(t *testing.T) {
	history := urltest.NewHistoryStorage()
	group := newHealthTestGroup(history, nil)
	group.recordFailure("leaf", context.Canceled)
	require.Empty(t, group.failures)
}

func TestLoadBalanceHealthDisabledByDefault(t *testing.T) {
	history := urltest.NewHistoryStorage()
	group := &LoadBalanceGroup{history: history, windowStart: time.Now()}
	group.recordFailure("leaf", errors.New("boom"))
	require.False(t, group.isExcluded("leaf"))
	require.False(t, group.healthEnabled())
	require.False(t, group.trackingEnabled())
}

func TestIsDirectLeafForHealth(t *testing.T) {
	require.True(t, isDirectLeafForHealth(&preMatchTestOutbound{tag: "leaf"}))
	require.True(t, isDirectLeafForHealth(&Selector{}))
	require.False(t, isDirectLeafForHealth(&URLTest{}))
	require.False(t, isDirectLeafForHealth(&LoadBalance{}))
}

func TestLoadBalanceStrategySkipsExcludedMember(t *testing.T) {
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("first", &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	history.StoreURLTestHistory("second", &adapter.URLTestHistory{Time: time.Now(), Delay: 20})
	first := &preMatchTestOutbound{tag: "first"}
	second := &preMatchTestOutbound{tag: "second"}
	group := newHealthTestGroup(history, []adapter.Outbound{first, second})
	group.excludeThreshold = 1
	group.recordFailure("first", errors.New("boom"))
	require.True(t, group.isExcluded("first"))
	strategy := strategyRoundRobin(group, "")
	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	for i := 0; i < 4; i++ {
		selected := strategy(metadata, true, nil)
		require.Same(t, second, selected)
	}
}

func TestLoadBalanceMemberConnectionFailureFromRoute(t *testing.T) {
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("first", &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	first := &preMatchTestOutbound{tag: "first"}
	group := newHealthTestGroup(history, []adapter.Outbound{first})
	group.excludeThreshold = 1
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{Network: N.NetworkTCP})
	ctx = adapter.WithConnectAttemptToken(ctx, 1)
	group.onMemberConnectionFailure(ctx, first, errors.New("boom"))
	require.True(t, group.isExcluded("first"))
	// Retry of the same logical connection is deduped.
	group.excludeThreshold = 2
	group.onMemberConnectionFailure(ctx, first, errors.New("boom"))
	require.Equal(t, 1, group.failures["first"])
	// A new connection failure is counted.
	next := adapter.WithConnectAttemptToken(ctx, 2)
	group.onMemberConnectionFailure(next, first, errors.New("boom"))
	require.Equal(t, 2, group.failures["first"])
}

type testCountingCloser struct {
	closed atomic.Bool
}

func (c *testCountingCloser) Close() error {
	c.closed.Store(true)
	return nil
}

func TestLoadBalanceTrackedConnectionInterruptAndWindowRollover(t *testing.T) {
	history := urltest.NewHistoryStorage()
	history.StoreURLTestHistory("first", &adapter.URLTestHistory{Time: time.Now(), Delay: 10})
	first := &preMatchTestOutbound{tag: "first"}
	group := newHealthTestGroup(history, []adapter.Outbound{first})
	group.excludeThreshold = 1
	group.interruptExistConns = true
	group.windowStart = time.Now().Add(-2 * excludeWindow)
	closer := &testCountingCloser{}
	detach := group.trackMemberConnection(first, &adapter.InboundContext{Network: N.NetworkTCP}, closer)
	require.NotNil(t, detach)
	// A window rollover must keep tracking live connections.
	group.healthAccess.Lock()
	group.rotateWindowLocked(time.Now())
	group.healthAccess.Unlock()
	require.Len(t, group.trackedConns["first"], 1)
	group.recordFailure("first", errors.New("boom"))
	require.Eventually(t, closer.closed.Load, time.Second, 10*time.Millisecond)
	detach()
	require.Empty(t, group.trackedConns)
}
