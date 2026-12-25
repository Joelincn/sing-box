package route

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	N "github.com/sagernet/sing/common/network"
)

type memberFailureListenerGroup struct {
	adapter.Outbound
	member      adapter.Outbound
	err         error
	notifyCalls int
	memberCalls int
}

func (g *memberFailureListenerGroup) Tag() string { return "group" }

func (g *memberFailureListenerGroup) OnConnectionFailure(context.Context) {
	g.notifyCalls++
}

func (g *memberFailureListenerGroup) OnMemberConnectionFailure(_ context.Context, member adapter.Outbound, err error) {
	g.memberCalls++
	g.member = member
	g.err = err
}

type trackingGroup struct {
	adapter.Outbound
	member   adapter.Outbound
	metadata *adapter.InboundContext
	tracked  io.Closer
	detached bool
}

func (g *trackingGroup) Tag() string { return "tracking" }

func (g *trackingGroup) TrackMemberConnection(member adapter.Outbound, metadata *adapter.InboundContext, closer io.Closer) func() {
	g.member = member
	g.metadata = metadata
	g.tracked = closer
	return func() { g.detached = true }
}

func TestNotifyConnectionFailureDispatchesMember(t *testing.T) {
	member := &testFlowOutbound{tag: "leaf"}
	listener := &memberFailureListenerGroup{}
	dialErr := errors.New("dial failed")
	notifyConnectionFailure(context.Background(), []adapter.Outbound{listener, member}, dialErr, true)
	if listener.memberCalls != 1 || listener.member != member || listener.err != dialErr {
		t.Fatalf("member callback calls=%d member=%v err=%v", listener.memberCalls, listener.member, listener.err)
	}
}

func TestRegisterInterruptTracksMemberAndDetaches(t *testing.T) {
	member := &testFlowOutbound{tag: "leaf"}
	tracker := &trackingGroup{}
	metadata := &adapter.InboundContext{Network: N.NetworkTCP}
	closer := &testCloser{}
	var closed bool
	onClose := registerInterruptWithMetadata([]adapter.Outbound{tracker, member}, closer, metadata, func(error) { closed = true })
	if tracker.member != member || tracker.metadata != metadata || tracker.tracked != closer {
		t.Fatal("member connection was not tracked")
	}
	onClose(nil)
	if !tracker.detached || !closed {
		t.Fatalf("detached=%v closed=%v", tracker.detached, closed)
	}
}

type testCloser struct{}

func (c *testCloser) Close() error { return nil }
