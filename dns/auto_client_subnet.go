package dns

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/dialer"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	mDNS "github.com/miekg/dns"
)

const (
	defaultAutoClientSubnetIPv4Prefix  = 24
	defaultAutoClientSubnetIPv6Prefix  = 56
	defaultAutoClientSubnetRefresh     = 60 * time.Minute
	defaultAutoClientSubnetStartupWait = 3 * time.Second
	defaultAutoClientSubnetTimeout     = 3 * time.Second
	defaultAutoClientSubnetRetry       = 30 * time.Second
	defaultAutoClientSubnetBootstrapTO = time.Second
)

var (
	defaultAutoClientSubnetProviders = []string{
		"https://myip.ipip.net",
		"https://ip.sb",
		"https://ifconfig.me/ip",
		"https://icanhazip.com",
		"https://ipinfo.io/ip",
		"https://api.ipify.org",
	}
	defaultAutoClientSubnetSTUNServers = []string{
		"stun.chat.bilibili.com:3478",
		"stun.cloudflare.com:3478",
		"stun.l.google.com:19302",
	}
	defaultAutoClientSubnetBootstrapDNS = []string{
		"223.5.5.5:53",
		"119.29.29.29:53",
		"114.114.114.114:53",
		"1.1.1.1:53",
		"8.8.8.8:53",
	}

	autoClientSubnetLabelPattern = regexp.MustCompile(`(?i)\b(?:ip|ipv4|ipv6)\s*[:：]\s*`)
	autoClientSubnetCGNAT        = netip.MustParsePrefix("100.64.0.0/10")
	autoClientSubnetFake4        = netip.MustParsePrefix("198.18.0.0/15")
	autoClientSubnetFake6        = netip.MustParsePrefix("fc00::/7")
)

type autoClientSubnetOptions struct {
	ipv4Bits             int
	ipv6Bits             int
	refreshInterval      time.Duration
	startupWait          time.Duration
	timeout              time.Duration
	providers            []string
	stunServers          []stunServerAddress
	bootstrapDNS         []netip.AddrPort
	useInterfaceFallback bool
	syncDNSStrategy      bool
}

type stunServerAddress struct {
	host string
	port uint16
}

type autoClientSubnetState struct {
	v4       netip.Prefix
	v6       netip.Prefix
	v4Source string
	v6Source string
}

type autoClientSubnetManager struct {
	ctx           context.Context
	logger        logger.Logger
	options       autoClientSubnetOptions
	state         atomic.Pointer[autoClientSubnetState]
	dialer        N.Dialer
	initialDone   chan struct{}
	initialOnce   sync.Once
	onStateChange func(v4, v6 netip.Prefix)

	startOnce sync.Once
	access    sync.Mutex
	pendingV4 netip.Prefix
	pendingV6 netip.Prefix
}

func newAutoClientSubnetManager(ctx context.Context, logger logger.Logger, raw *option.AutoClientSubnetOptions, onStateChange func(v4, v6 netip.Prefix)) (*autoClientSubnetManager, error) {
	options, err := normalizeAutoClientSubnetOptions(raw)
	if err != nil {
		return nil, err
	}
	return &autoClientSubnetManager{
		ctx:           ctx,
		logger:        logger,
		options:       options,
		initialDone:   make(chan struct{}),
		onStateChange: onStateChange,
	}, nil
}

func normalizeAutoClientSubnetOptions(raw *option.AutoClientSubnetOptions) (autoClientSubnetOptions, error) {
	if raw == nil {
		return autoClientSubnetOptions{}, E.New("missing options")
	}
	options := autoClientSubnetOptions{
		ipv4Bits:             defaultAutoClientSubnetIPv4Prefix,
		ipv6Bits:             defaultAutoClientSubnetIPv6Prefix,
		refreshInterval:      defaultAutoClientSubnetRefresh,
		startupWait:          defaultAutoClientSubnetStartupWait,
		timeout:              defaultAutoClientSubnetTimeout,
		useInterfaceFallback: true,
		syncDNSStrategy:      true,
	}
	if raw.IPv4Prefix != 0 {
		if raw.IPv4Prefix > 32 {
			return autoClientSubnetOptions{}, E.New("invalid ipv4_prefix: ", raw.IPv4Prefix)
		}
		options.ipv4Bits = int(raw.IPv4Prefix)
	}
	if raw.IPv6Prefix != 0 {
		if raw.IPv6Prefix > 128 {
			return autoClientSubnetOptions{}, E.New("invalid ipv6_prefix: ", raw.IPv6Prefix)
		}
		options.ipv6Bits = int(raw.IPv6Prefix)
	}
	if raw.RefreshInterval > 0 {
		options.refreshInterval = time.Duration(raw.RefreshInterval)
	}
	if raw.StartupWait != nil {
		startupWait := time.Duration(*raw.StartupWait)
		if startupWait < 0 {
			return autoClientSubnetOptions{}, E.New("invalid startup_wait: ", startupWait)
		}
		options.startupWait = startupWait
	}
	if raw.Timeout > 0 {
		options.timeout = time.Duration(raw.Timeout)
	}
	if raw.UseInterfaceFallback != nil {
		options.useInterfaceFallback = *raw.UseInterfaceFallback
	}
	if raw.SyncDNSStrategy != nil {
		options.syncDNSStrategy = *raw.SyncDNSStrategy
	}
	options.providers = append([]string(nil), raw.Providers...)
	if len(options.providers) == 0 {
		options.providers = append([]string(nil), defaultAutoClientSubnetProviders...)
	}
	for _, provider := range options.providers {
		parsed, err := url.Parse(strings.TrimSpace(provider))
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return autoClientSubnetOptions{}, E.New("invalid auto_client_subnet provider: ", provider)
		}
	}
	stunServers := append([]string(nil), raw.STUNServers...)
	if len(stunServers) == 0 {
		stunServers = append([]string(nil), defaultAutoClientSubnetSTUNServers...)
	}
	for _, server := range stunServers {
		parsed, err := parseStunServerAddress(server)
		if err != nil {
			return autoClientSubnetOptions{}, E.Cause(err, "invalid stun_servers entry: ", server)
		}
		options.stunServers = append(options.stunServers, parsed)
	}
	bootstrapServers := append([]string(nil), raw.BootstrapDNS...)
	if len(bootstrapServers) == 0 {
		bootstrapServers = append([]string(nil), defaultAutoClientSubnetBootstrapDNS...)
	}
	for _, server := range bootstrapServers {
		parsed, err := parseBootstrapServer(server)
		if err != nil {
			return autoClientSubnetOptions{}, E.Cause(err, "invalid bootstrap_dns entry: ", server)
		}
		options.bootstrapDNS = append(options.bootstrapDNS, parsed)
	}
	return options, nil
}

func parseBootstrapServer(value string) (netip.AddrPort, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return netip.AddrPort{}, E.New("empty address")
	}
	if addr, err := netip.ParseAddr(value); err == nil {
		return netip.AddrPortFrom(addr.Unmap(), 53), nil
	}
	host, portText, err := net.SplitHostPort(value)
	if err != nil {
		return netip.AddrPort{}, err
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.AddrPort{}, E.New("bootstrap DNS must be an IP address: ", host)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return netip.AddrPort{}, E.New("invalid port: ", portText)
	}
	return netip.AddrPortFrom(addr.Unmap(), uint16(port)), nil
}

func parseStunServerAddress(value string) (stunServerAddress, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return stunServerAddress{}, E.New("empty address")
	}
	if addr, err := netip.ParseAddr(value); err == nil {
		return stunServerAddress{host: addr.String(), port: 3478}, nil
	}
	host, portText, err := net.SplitHostPort(value)
	if err != nil {
		switch strings.Count(value, ":") {
		case 0:
			host, portText = value, "3478"
		case 1:
			parts := strings.SplitN(value, ":", 2)
			host, portText = parts[0], parts[1]
		default:
			return stunServerAddress{}, err
		}
	}
	if host == "" {
		return stunServerAddress{}, E.New("empty host")
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil || port == 0 {
		return stunServerAddress{}, E.New("invalid port: ", portText)
	}
	return stunServerAddress{host: host, port: uint16(port)}, nil
}

func (m *autoClientSubnetManager) start(scope *adapter.Scope) {
	m.startOnce.Do(func() {
		runContext, cancel := context.WithCancel(scope.Context())
		scope.Add(func() error {
			cancel()
			return nil
		})
		go m.run(runContext)
	})
}

func (m *autoClientSubnetManager) run(ctx context.Context) {
	m.logBypassWarning(ctx)
	directDialer, err := dialer.NewDefault(ctx, option.DialerOptions{})
	if err != nil {
		m.logger.Warn("auto client subnet: initialize direct dialer: ", err)
		m.markInitialDone()
		return
	}
	m.dialer = directDialer
	m.refresh(ctx)
	m.markInitialDone()
	for {
		delay := m.options.refreshInterval
		if state := m.state.Load(); state == nil && defaultAutoClientSubnetRetry < delay {
			delay = defaultAutoClientSubnetRetry
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		m.refresh(ctx)
	}
}

func (m *autoClientSubnetManager) logBypassWarning(ctx context.Context) {
	networkManager := service.FromContext[adapter.NetworkManager](ctx)
	if networkManager == nil {
		return
	}
	platformInterface := service.FromContext[adapter.PlatformInterface](ctx)
	platformNetworkInterfaces := platformInterface != nil && platformInterface.UsePlatformNetworkInterfaces()
	platformControl := platformInterface != nil && platformInterface.UsePlatformAutoDetectInterfaceControl()
	warning := autoClientSubnetBypassWarning(
		networkManager.AutoDetectInterface(),
		networkManager.DefaultOptions(),
		networkManager.AutoRedirectOutputMark(),
		platformNetworkInterfaces,
		platformControl,
	)
	if warning != "" {
		m.logger.Warn("auto client subnet: ", warning)
	}
}

func autoClientSubnetBypassWarning(autoDetect bool, defaultOptions adapter.NetworkOptions, autoRedirectMark uint32, platformNetworkInterfaces, platformControl bool) string {
	if platformNetworkInterfaces {
		if !autoDetect {
			return "route.auto_detect_interface is disabled; direct probes may not bypass the platform VPN/tunnel and can detect a wrong egress address; enable route.auto_detect_interface"
		}
		if !platformControl {
			return "platform does not provide AutoDetectInterfaceControl (VpnService protect); direct probes may not bypass the VPN/tunnel and can detect a wrong egress address; update the platform implementation"
		}
		return ""
	}
	if autoDetect || defaultOptions.BindInterface != "" || defaultOptions.RoutingMark != 0 || autoRedirectMark != 0 {
		return ""
	}
	return "no direct-route bypass is configured (route.auto_detect_interface, route.default_mark or tun.auto_redirect_output_mark); direct probes may follow the tunnel and detect a wrong egress address; configure one of them or disable auto_client_subnet"
}

func (m *autoClientSubnetManager) markInitialDone() {
	m.initialOnce.Do(func() {
		close(m.initialDone)
	})
}

func (m *autoClientSubnetManager) needsInitialWait(options adapter.DNSQueryOptions) bool {
	if m == nil || m.options.startupWait <= 0 || options.RemoveClientSubnet || options.ClientSubnet.IsValid() {
		return false
	}
	select {
	case <-m.initialDone:
		return false
	default:
		return true
	}
}

func (m *autoClientSubnetManager) waitInitial(ctx context.Context) {
	if m == nil || m.options.startupWait <= 0 {
		return
	}
	select {
	case <-m.initialDone:
		return
	default:
	}
	timer := time.NewTimer(m.options.startupWait)
	defer timer.Stop()
	select {
	case <-m.initialDone:
	case <-timer.C:
	case <-ctx.Done():
	}
}

type autoClientSubnetProbe struct {
	address netip.Addr
	votes   int
	source  string
	ok      bool
}

func (m *autoClientSubnetManager) refresh(ctx context.Context) {
	probeContext, cancel := context.WithTimeout(ctx, m.options.timeout*3)
	defer cancel()
	var v4, v6 autoClientSubnetProbe
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	go func() {
		defer waitGroup.Done()
		v4 = m.probeHTTPFamily(probeContext, false)
	}()
	go func() {
		defer waitGroup.Done()
		v6 = m.probeHTTPFamily(probeContext, true)
	}()
	waitGroup.Wait()
	if !v4.ok {
		stunContext, stunCancel := context.WithTimeout(ctx, m.options.timeout+time.Second)
		if address, ok := m.probeSTUN(stunContext, false); ok {
			v4 = autoClientSubnetProbe{address: address, votes: 1, source: "stun", ok: true}
		}
		stunCancel()
	}
	if !v6.ok {
		stunContext, stunCancel := context.WithTimeout(ctx, m.options.timeout+time.Second)
		if address, ok := m.probeSTUN(stunContext, true); ok {
			v6 = autoClientSubnetProbe{address: address, votes: 1, source: "stun", ok: true}
		}
		stunCancel()
	}
	if m.options.useInterfaceFallback {
		if !v4.ok {
			if address, ok := m.probeInterface(false); ok {
				v4 = autoClientSubnetProbe{address: address, votes: 1, source: "interface", ok: true}
			}
		}
		if !v6.ok {
			if address, ok := m.probeInterface(true); ok {
				v6 = autoClientSubnetProbe{address: address, votes: 1, source: "interface", ok: true}
			}
		}
	}
	m.applyProbe(v4, v6)
}

func (m *autoClientSubnetManager) probeHTTPFamily(ctx context.Context, wantIPv6 bool) autoClientSubnetProbe {
	qType := mDNS.TypeA
	if wantIPv6 {
		qType = mDNS.TypeAAAA
	}
	type providerResult struct {
		address netip.Addr
		source  string
	}
	results := make(chan providerResult, len(m.options.providers))
	for _, provider := range m.options.providers {
		go func(provider string) {
			requestContext, cancel := context.WithTimeout(ctx, m.options.timeout)
			defer cancel()
			address, err := m.fetchHTTPAddress(requestContext, provider, qType)
			if err != nil {
				m.logger.Debug("auto client subnet: provider ", provider, " (", qTypeString(wantIPv6), ") failed: ", err)
				results <- providerResult{}
				return
			}
			results <- providerResult{address: address, source: provider}
		}(provider)
	}
	var collected []providerResult
	for range m.options.providers {
		result := <-results
		if result.address.IsValid() {
			collected = append(collected, result)
		}
	}
	if len(collected) == 0 {
		return autoClientSubnetProbe{}
	}
	type vote struct {
		address netip.Addr
		count   int
		source  string
	}
	votes := make(map[netip.Addr]*vote)
	var order []netip.Addr
	for _, result := range collected {
		entry, loaded := votes[result.address]
		if !loaded {
			entry = &vote{address: result.address, source: result.source}
			votes[result.address] = entry
			order = append(order, result.address)
		}
		entry.count++
	}
	var best *vote
	for _, address := range order {
		entry := votes[address]
		if best == nil || entry.count > best.count {
			best = entry
		}
	}
	return autoClientSubnetProbe{address: best.address, votes: best.count, source: best.source, ok: true}
}

func qTypeString(ipv6 bool) string {
	if ipv6 {
		return "ipv6"
	}
	return "ipv4"
}

func (m *autoClientSubnetManager) fetchHTTPAddress(ctx context.Context, provider string, qType uint16) (netip.Addr, error) {
	parsedURL, err := url.Parse(provider)
	if err != nil {
		return netip.Addr{}, err
	}
	hostname := parsedURL.Hostname()
	if hostname == "" {
		return netip.Addr{}, E.New("missing hostname")
	}
	port := uint16(443)
	if parsedURL.Scheme == "http" {
		port = 80
	}
	if portText := parsedURL.Port(); portText != "" {
		parsedPort, parseErr := strconv.ParseUint(portText, 10, 16)
		if parseErr != nil || parsedPort == 0 {
			return netip.Addr{}, E.New("invalid port: ", portText)
		}
		port = uint16(parsedPort)
	}
	addresses, err := m.resolveHost(ctx, hostname, qType)
	if err != nil {
		return netip.Addr{}, err
	}
	if len(addresses) == 0 {
		return netip.Addr{}, E.New("no usable address resolved")
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs: adapter.RootPoolFromContext(ctx),
		},
		DialContext: func(dialContext context.Context, network, address string) (net.Conn, error) {
			var lastErr error
			for _, resolvedAddress := range addresses {
				conn, dialErr := m.dialer.DialContext(dialContext, "tcp", M.SocksaddrFrom(resolvedAddress, port))
				if dialErr == nil {
					return conn, nil
				}
				lastErr = dialErr
			}
			if lastErr == nil {
				lastErr = E.New("no dialable address")
			}
			return nil, lastErr
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
		Timeout:   m.options.timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, provider, nil)
	if err != nil {
		return netip.Addr{}, err
	}
	request.Header.Set("User-Agent", "sing-box")
	response, err := client.Do(request)
	if err != nil {
		return netip.Addr{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return netip.Addr{}, E.New("unexpected status ", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1024))
	if err != nil {
		return netip.Addr{}, err
	}
	address, ok := parseEchoAddress(string(body), qType == mDNS.TypeAAAA)
	if !ok {
		return netip.Addr{}, E.New("no usable address in response")
	}
	return address, nil
}

func parseEchoAddress(body string, wantIPv6 bool) (netip.Addr, bool) {
	body = autoClientSubnetLabelPattern.ReplaceAllString(body, " ")
	trimmed := strings.TrimSpace(body)
	if address, err := netip.ParseAddr(trimmed); err == nil && usableAutoSubnetAddress(address, wantIPv6) {
		return address.Unmap(), true
	}
	for _, candidate := range extractAddressCandidates(body) {
		if address, err := netip.ParseAddr(candidate); err == nil && usableAutoSubnetAddress(address, wantIPv6) {
			return address.Unmap(), true
		}
	}
	return netip.Addr{}, false
}

func extractAddressCandidates(body string) []string {
	var candidates []string
	addToken := func(token string) {
		if token == "" {
			return
		}
		candidates = append(candidates, token)
		if trimmed := strings.TrimLeft(token, ":"); trimmed != "" && trimmed != token {
			candidates = append(candidates, trimmed)
		}
		if trimmed := strings.TrimRight(token, "."); trimmed != "" && trimmed != token {
			candidates = append(candidates, trimmed)
		}
		// Labels such as "IPv4:1.2.3.4" or "IPv6:240e::1" merge the label's
		// trailing digit into the address run; also try every suffix after a
		// colon separator.
		for index := 0; index < len(token)-1; index++ {
			if token[index] == ':' {
				candidates = append(candidates, token[index+1:])
			}
		}
	}
	start := -1
	for index := 0; index <= len(body); index++ {
		var isAddressChar bool
		if index < len(body) {
			isAddressChar = isAutoSubnetAddressChar(body[index])
		}
		if isAddressChar {
			if start < 0 {
				start = index
			}
			continue
		}
		if start >= 0 {
			addToken(body[start:index])
			start = -1
		}
	}
	return candidates
}

func isAutoSubnetAddressChar(char byte) bool {
	return (char >= '0' && char <= '9') || (char >= 'a' && char <= 'f') || (char >= 'A' && char <= 'F') || char == ':' || char == '.'
}

func usableAutoSubnetAddress(address netip.Addr, wantIPv6 bool) bool {
	address = address.Unmap()
	if wantIPv6 {
		if !address.Is6() {
			return false
		}
	} else if !address.Is4() {
		return false
	}
	return isUsableEgressAddress(address)
}

func isUsableEgressAddress(address netip.Addr) bool {
	address = address.Unmap()
	if !address.IsValid() {
		return false
	}
	if address.IsLoopback() || address.IsPrivate() || address.IsLinkLocalUnicast() || address.IsLinkLocalMulticast() ||
		address.IsMulticast() || address.IsUnspecified() || address.IsInterfaceLocalMulticast() {
		return false
	}
	if !address.IsGlobalUnicast() {
		return false
	}
	if address.Is4() {
		if autoClientSubnetCGNAT.Contains(address) || autoClientSubnetFake4.Contains(address) {
			return false
		}
		if address.As4()[0] == 0 {
			return false
		}
	} else if autoClientSubnetFake6.Contains(address) {
		return false
	}
	return true
}

func (m *autoClientSubnetManager) resolveHost(ctx context.Context, host string, qType uint16) ([]netip.Addr, error) {
	host = strings.TrimSuffix(host, ".")
	if address, err := netip.ParseAddr(host); err == nil {
		if usableAutoSubnetAddress(address, qType == mDNS.TypeAAAA) {
			return []netip.Addr{address.Unmap()}, nil
		}
		return nil, E.New("address is not usable: ", host)
	}
	var lastErr error
	familyIPv6 := qType == mDNS.TypeAAAA
	attemptTimeout := defaultAutoClientSubnetBootstrapTO
	if m.options.timeout < attemptTimeout {
		attemptTimeout = m.options.timeout
	}
	for _, server := range m.options.bootstrapDNS {
		attemptContext, cancel := context.WithTimeout(ctx, attemptTimeout)
		addresses, err := m.queryBootstrap(attemptContext, server, host, qType)
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		var filtered []netip.Addr
		for _, address := range addresses {
			address = address.Unmap()
			if usableAutoSubnetAddress(address, familyIPv6) {
				filtered = append(filtered, address)
			}
		}
		if len(filtered) > 0 {
			return filtered, nil
		}
		lastErr = E.New("no usable address resolved for ", host)
	}
	if lastErr == nil {
		lastErr = E.New("no usable address resolved for ", host)
	}
	return nil, lastErr
}

func (m *autoClientSubnetManager) queryBootstrap(ctx context.Context, server netip.AddrPort, host string, qType uint16) ([]netip.Addr, error) {
	request := new(mDNS.Msg)
	request.SetQuestion(mDNS.Fqdn(host), qType)
	request.RecursionDesired = true
	requestData, err := request.Pack()
	if err != nil {
		return nil, err
	}
	var lastErr error
	for _, network := range []string{"udp", "tcp"} {
		conn, dialErr := m.dialer.DialContext(ctx, network, M.SocksaddrFrom(server.Addr(), server.Port()))
		if dialErr != nil {
			lastErr = dialErr
			continue
		}
		deadline := time.Now().Add(defaultAutoClientSubnetBootstrapTO)
		if contextDeadline, loaded := ctx.Deadline(); loaded && contextDeadline.Before(deadline) {
			deadline = contextDeadline
		}
		responseData, exchangeErr := exchangeDNSPacket(conn, network, requestData, deadline)
		_ = conn.Close()
		if exchangeErr != nil {
			lastErr = exchangeErr
			continue
		}
		response := new(mDNS.Msg)
		if unpackErr := response.Unpack(responseData); unpackErr != nil {
			lastErr = unpackErr
			continue
		}
		if response.Id != request.Id {
			lastErr = E.New("mismatched DNS response id")
			continue
		}
		if response.Rcode != mDNS.RcodeSuccess {
			lastErr = E.New("bootstrap DNS query failed: ", mDNS.RcodeToString[response.Rcode])
			continue
		}
		var addresses []netip.Addr
		for _, record := range response.Answer {
			switch answer := record.(type) {
			case *mDNS.A:
				if address, loaded := netip.AddrFromSlice(answer.A); loaded {
					addresses = append(addresses, address.Unmap())
				}
			case *mDNS.AAAA:
				if address, loaded := netip.AddrFromSlice(answer.AAAA); loaded {
					addresses = append(addresses, address.Unmap())
				}
			}
		}
		if len(addresses) > 0 {
			return addresses, nil
		}
		lastErr = E.New("empty bootstrap DNS answer")
	}
	if lastErr == nil {
		lastErr = E.New("bootstrap DNS query failed")
	}
	return nil, lastErr
}

func exchangeDNSPacket(conn net.Conn, network string, requestData []byte, deadline time.Time) ([]byte, error) {
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if N.NetworkName(network) == N.NetworkTCP {
		length := make([]byte, 2+len(requestData))
		binary.BigEndian.PutUint16(length[:2], uint16(len(requestData)))
		copy(length[2:], requestData)
		if _, err := conn.Write(length); err != nil {
			return nil, err
		}
		var responseLength [2]byte
		if _, err := io.ReadFull(conn, responseLength[:]); err != nil {
			return nil, err
		}
		responseData := make([]byte, binary.BigEndian.Uint16(responseLength[:]))
		if _, err := io.ReadFull(conn, responseData); err != nil {
			return nil, err
		}
		return responseData, nil
	}
	if _, err := conn.Write(requestData); err != nil {
		return nil, err
	}
	responseData := make([]byte, 4096)
	n, err := conn.Read(responseData)
	if err != nil {
		return nil, err
	}
	return responseData[:n], nil
}

func (m *autoClientSubnetManager) probeSTUN(ctx context.Context, wantIPv6 bool) (netip.Addr, bool) {
	type stunResult struct {
		address netip.Addr
	}
	results := make(chan stunResult, len(m.options.stunServers))
	for _, server := range m.options.stunServers {
		go func(server stunServerAddress) {
			address, err := m.fetchSTUNAddress(ctx, server, wantIPv6)
			if err != nil {
				m.logger.Debug("auto client subnet: stun ", server.host, " (", qTypeString(wantIPv6), ") failed: ", err)
				results <- stunResult{}
				return
			}
			results <- stunResult{address: address}
		}(server)
	}
	for range m.options.stunServers {
		result := <-results
		if result.address.IsValid() {
			return result.address, true
		}
	}
	return netip.Addr{}, false
}

func (m *autoClientSubnetManager) fetchSTUNAddress(ctx context.Context, server stunServerAddress, wantIPv6 bool) (netip.Addr, error) {
	qType := mDNS.TypeA
	if wantIPv6 {
		qType = mDNS.TypeAAAA
	}
	addresses, err := m.resolveHost(ctx, server.host, qType)
	if err != nil {
		return netip.Addr{}, err
	}
	var transactionID [12]byte
	if _, err = rand.Read(transactionID[:]); err != nil {
		return netip.Addr{}, err
	}
	request := buildSTUNBindingRequest(transactionID)
	deadline := time.Now().Add(m.options.timeout)
	if contextDeadline, loaded := ctx.Deadline(); loaded && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	var lastErr error
	for _, address := range addresses {
		conn, dialErr := m.dialer.DialContext(ctx, "udp", M.SocksaddrFrom(address, server.port))
		if dialErr != nil {
			lastErr = dialErr
			continue
		}
		if deadlineErr := conn.SetDeadline(deadline); deadlineErr != nil {
			_ = conn.Close()
			lastErr = deadlineErr
			continue
		}
		if _, writeErr := conn.Write(request); writeErr != nil {
			_ = conn.Close()
			lastErr = writeErr
			continue
		}
		responseData := make([]byte, 1024)
		n, readErr := conn.Read(responseData)
		_ = conn.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		mapped, ok := parseSTUNMappedAddress(responseData[:n], transactionID)
		if !ok {
			lastErr = E.New("invalid stun response")
			continue
		}
		if usableAutoSubnetAddress(mapped, wantIPv6) {
			return mapped.Unmap(), nil
		}
		lastErr = E.New("stun returned unusable address ", mapped)
	}
	if lastErr == nil {
		lastErr = E.New("no stun address")
	}
	return netip.Addr{}, lastErr
}

func buildSTUNBindingRequest(transactionID [12]byte) []byte {
	request := make([]byte, 20)
	binary.BigEndian.PutUint16(request[0:2], 0x0001)
	binary.BigEndian.PutUint16(request[2:4], 0)
	binary.BigEndian.PutUint32(request[4:8], 0x2112A442)
	copy(request[8:20], transactionID[:])
	return request
}

func parseSTUNMappedAddress(data []byte, transactionID [12]byte) (netip.Addr, bool) {
	if len(data) < 20 {
		return netip.Addr{}, false
	}
	if binary.BigEndian.Uint16(data[0:2]) != 0x0101 {
		return netip.Addr{}, false
	}
	if binary.BigEndian.Uint32(data[4:8]) != 0x2112A442 {
		return netip.Addr{}, false
	}
	if !bytes.Equal(data[8:20], transactionID[:]) {
		return netip.Addr{}, false
	}
	messageLength := int(binary.BigEndian.Uint16(data[2:4]))
	if 20+messageLength > len(data) {
		messageLength = len(data) - 20
	}
	offset := 20
	for offset+4 <= 20+messageLength {
		attributeType := binary.BigEndian.Uint16(data[offset : offset+2])
		attributeLength := int(binary.BigEndian.Uint16(data[offset+2 : offset+4]))
		valueStart := offset + 4
		valueEnd := valueStart + attributeLength
		if valueEnd > len(data) {
			break
		}
		value := data[valueStart:valueEnd]
		switch attributeType {
		case 0x0020:
			if address, ok := parseSTUNAddressAttribute(value, true, transactionID); ok {
				return address, true
			}
		case 0x0001:
			if address, ok := parseSTUNAddressAttribute(value, false, transactionID); ok {
				return address, true
			}
		}
		offset = valueStart + ((attributeLength+3)/4)*4
	}
	return netip.Addr{}, false
}

func parseSTUNAddressAttribute(value []byte, xor bool, transactionID [12]byte) (netip.Addr, bool) {
	if len(value) < 4 {
		return netip.Addr{}, false
	}
	family := value[1]
	switch family {
	case 0x01:
		if len(value) < 8 {
			return netip.Addr{}, false
		}
		addressBytes := value[4:8]
		if xor {
			addressBytes = xorBytes(addressBytes, []byte{0x21, 0x12, 0xa4, 0x42})
		}
		return netip.AddrFrom4([4]byte{addressBytes[0], addressBytes[1], addressBytes[2], addressBytes[3]}), true
	case 0x02:
		if len(value) < 20 {
			return netip.Addr{}, false
		}
		addressBytes := value[4:20]
		if xor {
			mask := make([]byte, 16)
			binary.BigEndian.PutUint32(mask[:4], 0x2112A442)
			copy(mask[4:], transactionID[:])
			addressBytes = xorBytes(addressBytes, mask)
		}
		var raw [16]byte
		copy(raw[:], addressBytes)
		return netip.AddrFrom16(raw), true
	}
	return netip.Addr{}, false
}

func xorBytes(input, mask []byte) []byte {
	output := make([]byte, len(input))
	for index := range input {
		output[index] = input[index] ^ mask[index]
	}
	return output
}

func (m *autoClientSubnetManager) probeInterface(wantIPv6 bool) (netip.Addr, bool) {
	networkManager := service.FromContext[adapter.NetworkManager](m.ctx)
	if networkManager == nil {
		return netip.Addr{}, false
	}
	checkInterface := func(networkInterface *adapter.NetworkInterface) (netip.Addr, bool) {
		if networkInterface == nil {
			return netip.Addr{}, false
		}
		for _, prefix := range networkInterface.Addresses {
			address := prefix.Addr().Unmap()
			if usableAutoSubnetAddress(address, wantIPv6) {
				return address, true
			}
		}
		return netip.Addr{}, false
	}
	if address, ok := checkInterface(networkManager.DefaultNetworkInterface()); ok {
		return address, true
	}
	for _, networkInterface := range networkManager.NetworkInterfaces() {
		if networkInterface.Flags&net.FlagLoopback != 0 {
			continue
		}
		name := networkInterface.Name
		if strings.HasPrefix(name, "tun") || strings.HasPrefix(name, "utun") || strings.HasPrefix(name, "tailscale") || strings.HasPrefix(name, "wg") {
			continue
		}
		if address, ok := checkInterface(&networkInterface); ok {
			return address, true
		}
	}
	return netip.Addr{}, false
}

func (m *autoClientSubnetManager) applyProbe(v4, v6 autoClientSubnetProbe) {
	if !v4.ok && !v6.ok {
		m.logger.Debug("auto client subnet: no egress address detected, keeping previous value")
		return
	}
	m.access.Lock()
	defer m.access.Unlock()
	var current autoClientSubnetState
	if stored := m.state.Load(); stored != nil {
		current = *stored
	}
	updated := current
	changed := m.state.Load() == nil
	if v4.ok {
		prefix := netip.PrefixFrom(v4.address.Unmap(), m.options.ipv4Bits).Masked()
		if next, accepted := acceptAutoClientSubnetCandidate(current.v4, prefix, v4.votes, &m.pendingV4); accepted {
			if next != updated.v4 {
				updated.v4 = next
				updated.v4Source = v4.source
				changed = true
			}
		}
	}
	if v6.ok {
		prefix := netip.PrefixFrom(v6.address.Unmap(), m.options.ipv6Bits).Masked()
		if next, accepted := acceptAutoClientSubnetCandidate(current.v6, prefix, v6.votes, &m.pendingV6); accepted {
			if next != updated.v6 {
				updated.v6 = next
				updated.v6Source = v6.source
				changed = true
			}
		}
	}
	if !changed || (updated.v4 == current.v4 && updated.v6 == current.v6 && m.state.Load() != nil) {
		return
	}
	m.state.Store(&updated)
	if m.options.syncDNSStrategy && m.onStateChange != nil {
		m.onStateChange(updated.v4, updated.v6)
	}
	v4Source := updated.v4Source
	if v4Source == "" {
		v4Source = "-"
	}
	v6Source := updated.v6Source
	if v6Source == "" {
		v6Source = "-"
	}
	m.logger.Info("auto client subnet: ipv4=", formatAutoClientSubnetPrefix(updated.v4), " ipv6=", formatAutoClientSubnetPrefix(updated.v6), " source=", v4Source, "/", v6Source)
}

func acceptAutoClientSubnetCandidate(current, candidate netip.Prefix, votes int, pending *netip.Prefix) (netip.Prefix, bool) {
	if !current.IsValid() {
		*pending = netip.Prefix{}
		return candidate, true
	}
	if candidate == current {
		*pending = netip.Prefix{}
		return current, false
	}
	if votes >= 2 || (*pending).IsValid() && *pending == candidate {
		*pending = netip.Prefix{}
		return candidate, true
	}
	*pending = candidate
	return current, false
}

func autoClientSubnetDomainStrategy(hasIPv4, hasIPv6 bool) C.DomainStrategy {
	switch {
	case hasIPv4 && hasIPv6:
		return C.DomainStrategyPreferIPv6
	case hasIPv4:
		return C.DomainStrategyIPv4Only
	case hasIPv6:
		return C.DomainStrategyIPv6Only
	default:
		return C.DomainStrategyAsIS
	}
}

func formatAutoClientSubnetPrefix(prefix netip.Prefix) string {
	if !prefix.IsValid() {
		return "-"
	}
	return prefix.String()
}

func (m *autoClientSubnetManager) prefixForMessage(message *mDNS.Msg) netip.Prefix {
	if m == nil {
		return netip.Prefix{}
	}
	state := m.state.Load()
	if state == nil {
		return netip.Prefix{}
	}
	wantIPv6 := false
	if message != nil && len(message.Question) > 0 && message.Question[0].Qtype == mDNS.TypeAAAA {
		wantIPv6 = true
	}
	if wantIPv6 {
		if state.v6.IsValid() {
			return state.v6
		}
		return state.v4
	}
	if state.v4.IsValid() {
		return state.v4
	}
	return state.v6
}
