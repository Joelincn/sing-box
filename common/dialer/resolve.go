package dialer

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/entryfailover"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

var (
	_ ResolveDialer               = (*resolveDialer)(nil)
	_ ResolveDialer               = (*resolveParallelNetworkDialer)(nil)
	_ ParallelNetworkDialer       = (*resolveParallelNetworkDialer)(nil)
	_ PacketDialerWithDestination = (*resolveParallelNetworkDialer)(nil)
)

type ResolveDialer interface {
	N.Dialer
	QueryOptions() adapter.DNSQueryOptions
}

type resolveDialer struct {
	transport     adapter.DNSTransportManager
	router        adapter.DNSRouter
	dialer        N.Dialer
	parallel      bool
	server        string
	initOnce      sync.Once
	initErr       error
	queryOptions  adapter.DNSQueryOptions
	fallbackDelay time.Duration
	entryFailover *entryfailover.Manager
}

func NewResolveDialer(ctx context.Context, dialer N.Dialer, parallel bool, server string, queryOptions adapter.DNSQueryOptions, fallbackDelay time.Duration, entryFailover bool) ResolveDialer {
	var entryFailoverManager *entryfailover.Manager
	if entryFailover {
		entryFailoverManager = service.FromContext[*entryfailover.Manager](ctx)
	}
	if parallelDialer, isParallel := dialer.(ParallelNetworkDialer); isParallel {
		return &resolveParallelNetworkDialer{
			resolveDialer{
				transport:     service.FromContext[adapter.DNSTransportManager](ctx),
				router:        service.FromContext[adapter.DNSRouter](ctx),
				dialer:        dialer,
				parallel:      parallel,
				server:        server,
				queryOptions:  queryOptions,
				fallbackDelay: fallbackDelay,
				entryFailover: entryFailoverManager,
			},
			parallelDialer,
		}
	}
	return &resolveDialer{
		transport:     service.FromContext[adapter.DNSTransportManager](ctx),
		router:        service.FromContext[adapter.DNSRouter](ctx),
		dialer:        dialer,
		parallel:      parallel,
		server:        server,
		queryOptions:  queryOptions,
		fallbackDelay: fallbackDelay,
		entryFailover: entryFailoverManager,
	}
}

type resolveParallelNetworkDialer struct {
	resolveDialer
	dialer ParallelNetworkDialer
}

func (d *resolveDialer) initialize() error {
	d.initOnce.Do(d.initServer)
	return d.initErr
}

func (d *resolveDialer) initServer() {
	if d.server == "" {
		return
	}
	transport, loaded := d.transport.Transport(d.server)
	if !loaded {
		d.initErr = E.New("domain resolver not found: " + d.server)
		return
	}
	d.queryOptions.Transport = transport
}

// dialWithEntryFailover races the resolved server addresses with the entry
// pool learned for the same provider zone. It reports whether the dial was
// handled, in which case the caller must return the given result.
func (d *resolveDialer) dialWithEntryFailover(ctx context.Context, dialer N.Dialer, network string, destination M.Socksaddr, addresses []netip.Addr) (net.Conn, bool, error) {
	if d.entryFailover == nil || !d.parallel || !destination.IsDomain() || N.NetworkName(network) != N.NetworkTCP {
		return nil, false, nil
	}
	d.entryFailover.Observe(destination.Fqdn, addresses)
	candidates := d.entryFailover.Candidates(destination.Fqdn, addresses)
	if len(candidates) < 2 {
		return nil, false, nil
	}
	fallbackDelay := d.entryFailover.FallbackDelay()
	if fallbackDelay <= 0 {
		fallbackDelay = d.fallbackDelay
	}
	conn, err := dialCandidateRace(ctx, dialer, network, destination, candidates, fallbackDelay, func(address netip.Addr) {
		if token, loaded := adapter.ConnectAttemptTokenFromContext(ctx); loaded {
			d.entryFailover.RecordDial(token, destination.Fqdn, address)
		} else {
			d.entryFailover.ReportSuccess(destination.Fqdn, address)
		}
	}, func(address netip.Addr) {
		d.entryFailover.ReportFailure(destination.Fqdn, address)
	})
	return conn, true, err
}

func (d *resolveDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	err := d.initialize()
	if err != nil {
		return nil, err
	}
	if !destination.IsDomain() {
		return d.dialer.DialContext(ctx, network, destination)
	}
	ctx = log.ContextWithOverrideLevel(ctx, log.LevelDebug)
	addresses, err := d.router.Lookup(ctx, destination.Fqdn, d.queryOptions)
	if err != nil {
		return nil, err
	}
	if conn, handled, failoverErr := d.dialWithEntryFailover(ctx, d.dialer, network, destination, addresses); handled {
		return conn, failoverErr
	}
	if d.parallel {
		return N.DialParallel(ctx, d.dialer, network, destination, addresses, addresses[0].Is6(), d.fallbackDelay)
	} else {
		return N.DialSerial(ctx, d.dialer, network, destination, addresses)
	}
}

func (d *resolveDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	conn, destinationAddress, err := d.ListenPacketWithDestination(ctx, destination)
	if err != nil {
		return nil, err
	}
	if !destinationAddress.IsValid() {
		return conn, nil
	}
	return bufio.NewNATPacketConn(bufio.NewPacketConn(conn), M.SocksaddrFrom(destinationAddress, destination.Port), destination), nil
}

func (d *resolveDialer) ListenPacketWithDestination(ctx context.Context, destination M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	err := d.initialize()
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if !destination.IsDomain() {
		conn, err := d.dialer.ListenPacket(ctx, destination)
		return conn, netip.Addr{}, err
	}
	ctx = log.ContextWithOverrideLevel(ctx, log.LevelDebug)
	addresses, err := d.router.Lookup(ctx, destination.Fqdn, d.queryOptions)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	return N.ListenSerial(ctx, d.dialer, destination, addresses)
}

func (d *resolveDialer) QueryOptions() adapter.DNSQueryOptions {
	return d.queryOptions
}

func (d *resolveDialer) Upstream() any {
	return d.dialer
}

func (d *resolveParallelNetworkDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if destination.IsDomain() {
		return d.DialParallelNetwork(ctx, network, destination, nil, nil, 0)
	}
	err := d.initialize()
	if err != nil {
		return nil, err
	}
	return d.dialer.DialContext(ctx, network, destination)
}

func (d *resolveParallelNetworkDialer) DialParallelNetwork(ctx context.Context, network string, destination M.Socksaddr, destinationAddresses []netip.Addr, strategy *C.NetworkStrategy, fallbackDelay time.Duration) (net.Conn, error) {
	err := d.initialize()
	if err != nil {
		return nil, err
	}
	if len(destinationAddresses) == 0 && destination.IsDomain() {
		ctx = log.ContextWithOverrideLevel(ctx, log.LevelDebug)
		destinationAddresses, err = d.router.Lookup(ctx, destination.Fqdn, d.queryOptions)
		if err != nil {
			return nil, err
		}
	}
	if conn, handled, failoverErr := d.dialWithEntryFailover(ctx, d.dialer, network, destination, destinationAddresses); handled {
		return conn, failoverErr
	}
	if fallbackDelay == 0 {
		fallbackDelay = d.fallbackDelay
	}
	if d.parallel || len(destinationAddresses) <= 1 {
		return d.dialer.DialParallelNetwork(ctx, network, destination, destinationAddresses, strategy, fallbackDelay)
	}
	var errors []error
	for _, address := range destinationAddresses {
		conn, err := d.dialer.DialParallelNetwork(ctx, network, destination, []netip.Addr{address}, strategy, fallbackDelay)
		if err == nil {
			return conn, nil
		}
		errors = append(errors, err)
	}
	return nil, E.Errors(errors...)
}

func (d *resolveParallelNetworkDialer) ListenSerialNetworkPacket(ctx context.Context, destination M.Socksaddr, destinationAddresses []netip.Addr, strategy *C.NetworkStrategy) (net.PacketConn, netip.Addr, error) {
	err := d.initialize()
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if len(destinationAddresses) == 0 && destination.IsDomain() {
		ctx = log.ContextWithOverrideLevel(ctx, log.LevelDebug)
		destinationAddresses, err = d.router.Lookup(ctx, destination.Fqdn, d.queryOptions)
		if err != nil {
			return nil, netip.Addr{}, err
		}
	}
	return d.dialer.ListenSerialNetworkPacket(ctx, destination, destinationAddresses, strategy)
}
