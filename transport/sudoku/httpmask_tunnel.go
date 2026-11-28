package sudoku

import (
	"context"
	"fmt"
	"net"
	"strings"

	"github.com/sagernet/sing-box/transport/sudoku/obfs/httpmask"
)

type HTTPMaskTunnelServer struct {
	cfg *ProtocolConfig
	ts  *httpmask.TunnelServer
}

func NewHTTPMaskTunnelServer(cfg *ProtocolConfig) *HTTPMaskTunnelServer {
	if cfg == nil {
		return &HTTPMaskTunnelServer{}
	}

	var ts *httpmask.TunnelServer
	if !cfg.DisableHTTPMask {
		switch strings.ToLower(strings.TrimSpace(cfg.HTTPMaskMode)) {
		case "stream", "poll", "auto":
			ts = httpmask.NewTunnelServer(httpmask.TunnelServerOptions{Mode: cfg.HTTPMaskMode})
		}
	}
	return &HTTPMaskTunnelServer{cfg: cfg, ts: ts}
}

func (s *HTTPMaskTunnelServer) Close() error {
	if s == nil || s.ts == nil {
		return nil
	}
	return s.ts.Close()
}

// WrapConn inspects an accepted TCP connection and upgrades it to an HTTP tunnel stream when needed.
//
// Returns:
//   - done=true: this TCP connection has been fully handled (e.g., stream/poll control request), caller should return
//   - done=false: handshakeConn+cfg are ready for ServerHandshake
func (s *HTTPMaskTunnelServer) WrapConn(rawConn net.Conn) (handshakeConn net.Conn, cfg *ProtocolConfig, done bool, err error) {
	if rawConn == nil {
		return nil, nil, true, fmt.Errorf("nil conn")
	}
	if s == nil {
		return rawConn, nil, false, nil
	}
	if s.ts == nil {
		return rawConn, s.cfg, false, nil
	}

	res, c, err := s.ts.HandleConn(rawConn)
	if err != nil {
		return nil, nil, true, err
	}

	switch res {
	case httpmask.HandleDone:
		return nil, nil, true, nil
	case httpmask.HandlePassThrough:
		return c, s.cfg, false, nil
	case httpmask.HandleStartTunnel:
		inner := *s.cfg
		inner.DisableHTTPMask = true
		return c, &inner, false, nil
	default:
		return nil, nil, true, nil
	}
}

type TunnelDialer func(ctx context.Context, network, addr string) (net.Conn, error)

// DialHTTPMaskTunnel dials a CDN-capable HTTP tunnel (stream/poll/auto/ws) and
// returns a stream carrying raw Sudoku bytes.
//
// When upgrade is non-nil the KIP handshake is carried inside the tunnel
// establishment (early handshake) and the returned conn is already a session
// conn; otherwise upgrade runs after the tunnel is up.
func DialHTTPMaskTunnel(ctx context.Context, serverAddress string, cfg *ProtocolConfig, dial TunnelDialer, upgrade func(net.Conn) (net.Conn, error)) (net.Conn, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config is required")
	}
	if cfg.DisableHTTPMask {
		return nil, fmt.Errorf("http mask is disabled")
	}
	switch strings.ToLower(strings.TrimSpace(cfg.HTTPMaskMode)) {
	case "stream", "poll", "auto", "ws":
	default:
		return nil, fmt.Errorf("http_mask_mode=%q does not use http tunnel", cfg.HTTPMaskMode)
	}

	var (
		earlyHandshake *httpmask.ClientEarlyHandshake
		err            error
	)
	if upgrade != nil {
		earlyHandshake, err = newClientHTTPMaskEarlyHandshake(cfg)
		if err != nil {
			return nil, err
		}
	}

	return httpmask.DialTunnel(ctx, serverAddress, httpmask.TunnelDialOptions{
		Mode:         cfg.HTTPMaskMode,
		TLSEnabled:   cfg.HTTPMaskTLSEnabled,
		HostOverride: cfg.HTTPMaskHost,
		PathRoot:     cfg.HTTPMaskPathRoot,
		Multiplex:    cfg.HTTPMaskMultiplex,
		// Auth must use the canonical public seed (same as the server-side
		// ServerAEADSeed), not the raw user key. Matches upstream/Mihomo.
		AuthKey:        ClientAEADSeed(cfg.Key),
		EarlyHandshake: earlyHandshake,
		Upgrade:        upgrade,
		DialContext:    dial,
	})
}

// newClientHTTPMaskEarlyHandshake builds the client early-handshake payload for
// this config (a ClientHello encoded with the tunnel's table).
func newClientHTTPMaskEarlyHandshake(cfg *ProtocolConfig) (*httpmask.ClientEarlyHandshake, error) {
	choice, err := pickClientTable(cfg)
	if err != nil {
		return nil, err
	}
	return NewHTTPMaskClientEarlyHandshake(
		EarlyCodecConfig{
			PSK:                ClientAEADSeed(cfg.Key),
			AEAD:               cfg.AEADMethod,
			EnablePureDownlink: cfg.EnablePureDownlink,
			PaddingMin:         cfg.PaddingMin,
			PaddingMax:         cfg.PaddingMax,
		},
		choice.Table,
		choice.Hint,
		choice.HasHint,
		kipUserHashFromKey(cfg.Key),
		KIPFeatAll,
	)
}
