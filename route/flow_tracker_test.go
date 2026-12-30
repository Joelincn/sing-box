package route

import (
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-tun"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type testFlowHandle struct {
	closed bool
}

func (h *testFlowHandle) CloseFlow() {
	h.closed = true
}

func TestFlowInterrupterTracksMembers(t *testing.T) {
	tracker := &trackingGroup{}
	member := &testFlowOutbound{tag: "leaf"}
	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	interrupter := newFlowInterrupter([]adapter.Outbound{tracker, member}, metadata)
	require.NotNil(t, interrupter)

	handle := &testFlowHandle{}
	interrupter.AttachFlow(handle)
	require.Same(t, member, tracker.member)
	require.Same(t, metadata, tracker.metadata)
	require.NotNil(t, tracker.tracked)

	interrupter.CloseFlow(tun.FlowCloseReset)
	require.True(t, tracker.detached)
}
