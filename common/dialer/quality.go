package dialer

import (
	"context"
	"net"
	"strings"

	"github.com/sagernet/sing-box/common/outboundquality"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// qualityDialer wraps outbound server TCP connections with the passive
// throughput sampler. It only sits on outbound server dialers
// (dialer.NewOutbound), not on DNS transports, NTP or inbound dialers.
type qualityDialer struct {
	N.Dialer
	manager *outboundquality.Manager
	tag     string
}

func newQualityDialer(base N.Dialer, manager *outboundquality.Manager, tag string) N.Dialer {
	if manager == nil || tag == "" {
		return base
	}
	return &qualityDialer{Dialer: base, manager: manager, tag: tag}
}

func (d *qualityDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	conn, err := d.Dialer.DialContext(ctx, network, destination)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(network, "tcp") {
		conn = outboundquality.NewConn(conn, d.manager, d.tag)
	}
	return conn, nil
}

func (d *qualityDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return d.Dialer.ListenPacket(ctx, destination)
}
