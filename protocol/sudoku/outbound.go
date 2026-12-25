package sudoku

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/dialer"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	sudokut "github.com/sagernet/sing-box/transport/sudoku"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.SudokuOutboundOptions](registry, C.TypeSudoku, NewOutbound)
}

type Outbound struct {
	outbound.Adapter
	ctx              context.Context
	dialer           N.Dialer
	server           M.Socksaddr
	baseConf         sudokut.ProtocolConfig
	httpMaskStrategy string
}

func NewOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SudokuOutboundOptions) (adapter.Outbound, error) {
	if options.Server == "" {
		return nil, E.New("missing server")
	}
	if options.ServerPort == 0 {
		return nil, E.New("missing server_port")
	}
	if options.Key == "" {
		return nil, E.New("missing key")
	}

	outboundDialer, err := dialer.NewOutbound(ctx, tag, options.DialerOptions, options.ServerIsDomain())
	if err != nil {
		return nil, err
	}

	defaultConf := sudokut.DefaultConfig()

	tableType := strings.TrimSpace(options.ASCII)
	if tableType == "" {
		tableType = "prefer_ascii"
	}

	paddingMin := defaultConf.PaddingMin
	paddingMax := defaultConf.PaddingMax
	if options.PaddingMin != nil {
		paddingMin = *options.PaddingMin
	}
	if options.PaddingMax != nil {
		paddingMax = *options.PaddingMax
	}
	if options.PaddingMin == nil && options.PaddingMax != nil && paddingMax < paddingMin {
		paddingMin = paddingMax
	}
	if options.PaddingMax == nil && options.PaddingMin != nil && paddingMax < paddingMin {
		paddingMax = paddingMin
	}

	enablePureDownlink := defaultConf.EnablePureDownlink
	if options.EnablePureDownlink != nil {
		enablePureDownlink = *options.EnablePureDownlink
	}

	serverAddress := net.JoinHostPort(options.Server, strconv.Itoa(int(options.ServerPort)))
	baseConf := sudokut.ProtocolConfig{
		ServerAddress:           serverAddress,
		Key:                     options.Key,
		AEADMethod:              defaultConf.AEADMethod,
		PaddingMin:              paddingMin,
		PaddingMax:              paddingMax,
		EnablePureDownlink:      enablePureDownlink,
		HandshakeTimeoutSeconds: defaultConf.HandshakeTimeoutSeconds,
		DisableHTTPMask:         options.DisableHTTPMask,
		HTTPMaskMode:            defaultConf.HTTPMaskMode,
		HTTPMaskTLSEnabled:      options.HTTPMaskTLS,
		HTTPMaskHost:            options.HTTPMaskHost,
		HTTPMaskPathRoot:        options.HTTPMaskPathRoot,
		HTTPMaskMultiplex:       options.HTTPMaskMultiplex,
	}
	if options.AEADMethod != "" {
		baseConf.AEADMethod = options.AEADMethod
	}
	if options.HTTPMaskMode != "" {
		baseConf.HTTPMaskMode = options.HTTPMaskMode
	}

	// NewTableWithCustom natively supports directional modes
	// (up_ascii_down_entropy/up_entropy_down_ascii): the returned table
	// carries its opposite-direction table internally (see OppositeDirection).
	tables, err := sudokut.NewTablesWithCustomPatterns(sudokut.ClientAEADSeed(options.Key), tableType, options.CustomTable, options.CustomTables)
	if err != nil {
		return nil, E.Cause(err, "build table(s)")
	}
	if len(tables) == 1 {
		baseConf.Table = tables[0]
	} else {
		baseConf.Tables = tables
	}

	return &Outbound{
		Adapter:          outbound.NewAdapterWithDialerOptions(C.TypeSudoku, tag, []string{N.NetworkTCP, N.NetworkUDP}, options.DialerOptions),
		ctx:              ctx,
		dialer:           outboundDialer,
		server:           options.ServerOptions.Build(),
		baseConf:         baseConf,
		httpMaskStrategy: options.HTTPMaskStrategy,
	}, nil
}

func (h *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination

	switch N.NetworkName(network) {
	case N.NetworkTCP:
		metadata.Network = N.NetworkTCP
		return h.dialTCP(ctx, destination)
	case N.NetworkUDP:
		metadata.Network = N.NetworkUDP
		packetConn, err := h.dialUoT(ctx)
		if err != nil {
			return nil, err
		}
		return bufio.NewBindPacketConn(packetConn, destination), nil
	default:
		return nil, os.ErrInvalid
	}
}

func (h *Outbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	metadata.Network = N.NetworkUDP
	return h.dialUoT(ctx)
}

func (h *Outbound) dialTCP(ctx context.Context, destination M.Socksaddr) (net.Conn, error) {
	cfg := h.baseConf
	cfg.TargetAddress = destination.String()
	if err := cfg.ValidateClient(); err != nil {
		return nil, err
	}

	dialFn := func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		return h.dialer.DialContext(dialCtx, network, M.ParseSocksaddr(addr))
	}

	handshakeCfg, tunnelMode := handshakeConfig(cfg)
	handshake := func(rawConn net.Conn) (net.Conn, error) {
		return sudokut.ClientHandshakeWithContext(ctx, rawConn, &handshakeCfg, sudokut.ClientHandshakeOptions{HTTPMaskStrategy: h.httpMaskStrategy})
	}

	c, err := h.openStream(ctx, cfg, tunnelMode, dialFn, handshake)
	if err != nil {
		return nil, err
	}

	addrBuf, err := sudokut.EncodeAddress(cfg.TargetAddress)
	if err != nil {
		common.Close(c)
		return nil, fmt.Errorf("encode target address failed: %w", err)
	}
	// The server expects a KIP OpenTCP control message carrying the target
	// address (same as upstream Mihomo), not a bare SOCKS5 address.
	if err := sudokut.WriteKIPMessage(c, sudokut.KIPTypeOpenTCP, addrBuf); err != nil {
		common.Close(c)
		return nil, fmt.Errorf("send target address failed: %w", err)
	}

	return c, nil
}

// handshakeConfig returns the config to handshake with (HTTP mask disabled once
// a tunnel carried the handshake) and whether a tunnel mode is in use.
func handshakeConfig(cfg sudokut.ProtocolConfig) (sudokut.ProtocolConfig, bool) {
	if cfg.DisableHTTPMask {
		return cfg, false
	}
	switch strings.ToLower(strings.TrimSpace(cfg.HTTPMaskMode)) {
	case "stream", "poll", "auto", "ws":
		cfg.DisableHTTPMask = true
		return cfg, true
	}
	return cfg, false
}

// openStream establishes the transport and runs the handshake. In tunnel mode
// the handshake rides inside the tunnel establishment (early handshake) and
// falls back to running it over the established stream, matching upstream.
func (h *Outbound) openStream(ctx context.Context, cfg sudokut.ProtocolConfig, tunnelMode bool, dialFn func(context.Context, string, string) (net.Conn, error), handshake func(net.Conn) (net.Conn, error)) (net.Conn, error) {
	if tunnelMode {
		return sudokut.DialHTTPMaskTunnel(ctx, cfg.ServerAddress, &cfg, dialFn, handshake)
	}
	rawConn, err := h.dialer.DialContext(ctx, N.NetworkTCP, h.server)
	if err != nil {
		return nil, err
	}
	c, err := handshake(rawConn)
	if err != nil {
		common.Close(rawConn)
		return nil, err
	}
	return c, nil
}

func (h *Outbound) dialUoT(ctx context.Context) (net.PacketConn, error) {
	cfg := h.baseConf
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	dialFn := func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		return h.dialer.DialContext(dialCtx, network, M.ParseSocksaddr(addr))
	}

	handshakeCfg, tunnelMode := handshakeConfig(cfg)
	handshake := func(rawConn net.Conn) (net.Conn, error) {
		return sudokut.ClientHandshakeWithContext(ctx, rawConn, &handshakeCfg, sudokut.ClientHandshakeOptions{HTTPMaskStrategy: h.httpMaskStrategy})
	}

	c, err := h.openStream(ctx, cfg, tunnelMode, dialFn, handshake)
	if err != nil {
		return nil, err
	}

	// The server expects a KIP StartUoT control message before the datagram
	// stream (same as upstream Mihomo).
	if err := sudokut.WriteKIPMessage(c, sudokut.KIPTypeStartUoT, nil); err != nil {
		common.Close(c)
		return nil, fmt.Errorf("send uot preface failed: %w", err)
	}

	return sudokut.NewUoTPacketConn(c), nil
}
