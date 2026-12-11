// Package entryfailover learns the shared entry servers of a provider from
// the domains that are already present in the configuration, and exposes them
// as additional dial candidates.
//
// Providers commonly publish a single entry address per node domain, while a
// handful of entry servers actually accept connections for every node (they
// dispatch by port, SNI or Host). When such a shared pool exists, a dial to a
// dead entry can transparently fail over to a live one without changing the
// node, the egress address, or any protocol field.
//
// The pool is derived purely from DNS answers of the configured node domains:
// an address is considered shared when it is returned for at least two node
// domains of the same base zone, and the zone has at most a few addresses in
// total. Zones where every node has its own address (typical CDN style) are
// left alone.
package entryfailover

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/logger"
)

const (
	// DefaultFallbackDelay is the delay before a second candidate is dialed.
	DefaultFallbackDelay = 500 * time.Millisecond
	// DefaultRefreshInterval is how often the seed domains are re-resolved.
	DefaultRefreshInterval = 10 * time.Minute
	// DefaultMaxCandidates caps the number of raced entry candidates.
	DefaultMaxCandidates = 4

	defaultMaxZoneAddresses = 8
	defaultMinSharedDomains = 3
	minSharedAddresses      = 2
	seedConcurrency         = 8
	seedTimeout             = 5 * time.Second
	staleIntervals          = 3
	logInterval             = time.Minute
)

// Policy is the runtime configuration of the manager.
type Policy struct {
	FallbackDelay    time.Duration
	RefreshInterval  time.Duration
	MaxCandidates    int
	MinSharedDomains int
	MaxZoneAddresses int
	IncludeZones     []string
	ExcludeZones     []string
}

// ResolverFunc resolves a domain to its current addresses.
type ResolverFunc func(ctx context.Context, domain string) ([]netip.Addr, error)

// Manager tracks entry zones and produces dial candidates.
type Manager struct {
	logger           logger.Logger
	resolve          ResolverFunc
	fallbackDelay    time.Duration
	refreshInterval  time.Duration
	maxCandidates    int
	minSharedDomains int
	maxZoneAddresses int
	includeZones     []string
	excludeZones     []string
	seeds            []string
	tagDomains       map[string]string

	ctx    context.Context
	cancel context.CancelFunc

	access   sync.RWMutex
	zones    map[string]*zoneInfo
	lastGood map[string]netip.Addr
	lastLog  map[string]logRecord
	pending  map[adapter.ConnectAttemptToken]pendingDial
}

type zoneInfo struct {
	domains   map[string]time.Time
	addresses map[netip.Addr]*addressInfo
}

type addressInfo struct {
	domains  map[string]struct{}
	lastSeen time.Time
}

type sharedEntry struct {
	address  netip.Addr
	lastSeen time.Time
}

type logRecord struct {
	address netip.Addr
	at      time.Time
}

// pendingDial is an entry that won the TCP race for a logical connection. It
// is pinned only after the complete outbound handshake succeeds.
type pendingDial struct {
	domain  string
	address netip.Addr
	at      time.Time
}

const pendingDialTTL = time.Minute

func normalizePolicy(policy Policy) Policy {
	if policy.FallbackDelay <= 0 {
		policy.FallbackDelay = DefaultFallbackDelay
	}
	if policy.RefreshInterval <= 0 {
		policy.RefreshInterval = DefaultRefreshInterval
	}
	if policy.MaxCandidates <= 0 {
		policy.MaxCandidates = DefaultMaxCandidates
	}
	if policy.MinSharedDomains <= 0 {
		policy.MinSharedDomains = defaultMinSharedDomains
	}
	if policy.MinSharedDomains < minSharedAddresses {
		policy.MinSharedDomains = minSharedAddresses
	}
	if policy.MaxZoneAddresses <= 0 {
		policy.MaxZoneAddresses = defaultMaxZoneAddresses
	}
	return policy
}

// New creates a manager for the given seed domains. It returns nil when the
// policy is disabled or there is nothing to learn from.
func New(ctx context.Context, logger logger.Logger, policy Policy, seeds []string, tagDomains map[string]string, resolve ResolverFunc) *Manager {
	policy = normalizePolicy(policy)
	ctx, cancel := context.WithCancel(ctx)
	uniqueSeeds := make([]string, 0, len(seeds))
	seen := make(map[string]struct{}, len(seeds))
	for _, seed := range seeds {
		seed = strings.ToLower(strings.TrimSuffix(seed, "."))
		if seed == "" {
			continue
		}
		if _, loaded := seen[seed]; loaded {
			continue
		}
		seen[seed] = struct{}{}
		uniqueSeeds = append(uniqueSeeds, seed)
	}
	if resolve == nil {
		cancel()
		return nil
	}
	return &Manager{
		logger:           logger,
		resolve:          resolve,
		fallbackDelay:    policy.FallbackDelay,
		refreshInterval:  policy.RefreshInterval,
		maxCandidates:    policy.MaxCandidates,
		minSharedDomains: policy.MinSharedDomains,
		maxZoneAddresses: policy.MaxZoneAddresses,
		includeZones:     policy.IncludeZones,
		excludeZones:     policy.ExcludeZones,
		seeds:            uniqueSeeds,
		tagDomains:       tagDomains,
		ctx:              ctx,
		cancel:           cancel,
		zones:            make(map[string]*zoneInfo),
		lastGood:         make(map[string]netip.Addr),
		lastLog:          make(map[string]logRecord),
		pending:          make(map[adapter.ConnectAttemptToken]pendingDial),
	}
}

func (m *Manager) Name() string {
	return "entry-failover"
}

func (m *Manager) FallbackDelay() time.Duration {
	return m.fallbackDelay
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	switch stage {
	case adapter.StartStateInitialize:
		scope.Add(func() error {
			m.Close()
			return nil
		})
	case adapter.StartStatePostStart:
		go m.run()
	}
	return nil
}

func (m *Manager) Close() error {
	m.cancel()
	return nil
}

func (m *Manager) run() {
	m.refresh()
	ticker := time.NewTicker(m.refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.refresh()
		}
	}
}

func (m *Manager) refresh() {
	sem := make(chan struct{}, seedConcurrency)
	var waitGroup sync.WaitGroup
	for _, seed := range m.seeds {
		select {
		case <-m.ctx.Done():
			waitGroup.Wait()
			return
		case sem <- struct{}{}:
		}
		waitGroup.Add(1)
		go func(seed string) {
			defer waitGroup.Done()
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(m.ctx, seedTimeout)
			addresses, err := m.resolve(ctx, seed)
			cancel()
			if err != nil || len(addresses) == 0 {
				return
			}
			m.Observe(seed, addresses)
		}(seed)
	}
	waitGroup.Wait()
	m.prune()
}

// Observe records the addresses returned for a node domain.
func (m *Manager) Observe(domain string, addresses []netip.Addr) {
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	if domain == "" || len(addresses) == 0 {
		return
	}
	zone := baseZone(domain)
	now := time.Now()
	m.access.Lock()
	defer m.access.Unlock()
	info, loaded := m.zones[zone]
	if !loaded {
		info = &zoneInfo{
			domains:   make(map[string]time.Time),
			addresses: make(map[netip.Addr]*addressInfo),
		}
		m.zones[zone] = info
	}
	info.domains[domain] = now
	for _, address := range addresses {
		address = address.Unmap()
		if !address.IsValid() {
			continue
		}
		stat, loaded := info.addresses[address]
		if !loaded {
			stat = &addressInfo{domains: make(map[string]struct{})}
			info.addresses[address] = stat
		}
		stat.domains[domain] = struct{}{}
		stat.lastSeen = now
	}
}

// Candidates returns the ordered dial candidates for a server domain.
// The resolved addresses always come first unless a recent winner is known;
// shared pool addresses are appended when the zone qualifies.
func (m *Manager) Candidates(domain string, resolved []netip.Addr) []netip.Addr {
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	ordered := dedupeAddresses(resolved)
	if m == nil || domain == "" {
		return ordered
	}
	zone := baseZone(domain)
	if !m.zoneAllowed(zone) {
		return ordered
	}
	m.access.RLock()
	info, loaded := m.zones[zone]
	var shared []sharedEntry
	if loaded && len(info.addresses) > 0 && len(info.addresses) <= m.maxZoneAddresses {
		for address, stat := range info.addresses {
			if len(stat.domains) >= m.minSharedDomains {
				shared = append(shared, sharedEntry{address: address, lastSeen: stat.lastSeen})
			}
		}
	}
	lastGood, hasLastGood := m.lastGood[domain]
	m.access.RUnlock()
	if len(shared) < minSharedAddresses {
		return ordered
	}
	// Providers may rotate entry addresses; try the most recently observed
	// ones first so a stale address costs at most one staggered attempt.
	slices.SortFunc(shared, func(a, b sharedEntry) int {
		if !a.lastSeen.Equal(b.lastSeen) {
			return b.lastSeen.Compare(a.lastSeen)
		}
		return a.address.Compare(b.address)
	})
	candidates := make([]netip.Addr, 0, len(ordered)+len(shared))
	if hasLastGood && (slices.Contains(ordered, lastGood) || containsShared(shared, lastGood)) {
		candidates = append(candidates, lastGood)
	}
	for _, address := range ordered {
		if !slices.Contains(candidates, address) {
			candidates = append(candidates, address)
		}
	}
	for _, entry := range shared {
		if !slices.Contains(candidates, entry.address) {
			candidates = append(candidates, entry.address)
		}
	}
	if len(candidates) > m.maxCandidates {
		candidates = candidates[:m.maxCandidates]
	}
	return candidates
}

// RecordDial remembers the entry that won the TCP race for one logical
// connection. It only becomes the preferred entry after Confirm, so a shared
// pool entry that accepts TCP but fails the outbound handshake is never
// pinned by a probe or a failed connection.
func (m *Manager) RecordDial(token adapter.ConnectAttemptToken, domain string, address netip.Addr) {
	if m == nil {
		return
	}
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	if domain == "" || !address.IsValid() {
		return
	}
	now := time.Now()
	m.access.Lock()
	m.pending[token] = pendingDial{domain: domain, address: address.Unmap(), at: now}
	for key, value := range m.pending {
		if now.Sub(value.at) > pendingDialTTL {
			delete(m.pending, key)
		}
	}
	m.access.Unlock()
}

// Confirm pins the entry recorded for a logical connection, after its
// complete outbound handshake succeeded.
func (m *Manager) Confirm(token adapter.ConnectAttemptToken) {
	if m == nil {
		return
	}
	m.access.Lock()
	record, loaded := m.pending[token]
	if loaded {
		delete(m.pending, token)
	}
	m.access.Unlock()
	if !loaded {
		return
	}
	m.ReportSuccess(record.domain, record.address)
}

// Discard drops the pending entry of a connection that failed.
func (m *Manager) Discard(token adapter.ConnectAttemptToken) {
	if m == nil {
		return
	}
	m.access.Lock()
	delete(m.pending, token)
	m.access.Unlock()
}

// ReportSuccess pins the entry that completed the dial for this domain.
func (m *Manager) ReportSuccess(domain string, address netip.Addr) {
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	if domain == "" {
		return
	}
	address = address.Unmap()
	m.access.Lock()
	previous, hasPrevious := m.lastGood[domain]
	m.lastGood[domain] = address
	now := time.Now()
	record, hasRecord := m.lastLog[domain]
	switched := hasPrevious && previous != address
	shouldLog := switched
	if shouldLog && hasRecord && record.address == address && now.Sub(record.at) < logInterval {
		shouldLog = false
	}
	if shouldLog {
		m.lastLog[domain] = logRecord{address: address, at: now}
	}
	m.access.Unlock()
	if m.logger == nil {
		return
	}
	if shouldLog {
		m.logger.Info("entry failover: switched ", domain, " -> ", address)
	} else if !hasPrevious {
		m.logger.Debug("entry failover: pinned ", domain, " via ", address)
	}
}

// ReportOutboundFailure demotes the entry remembered for an outbound after the
// complete outbound handshake failed, so the next attempt prefers another
// entry instead of pinning a wrong one.
func (m *Manager) ReportOutboundFailure(tag string) {
	if m == nil || tag == "" {
		return
	}
	m.access.RLock()
	domain := m.tagDomains[tag]
	m.access.RUnlock()
	if domain == "" {
		return
	}
	m.access.Lock()
	address, loaded := m.lastGood[domain]
	if loaded {
		delete(m.lastGood, domain)
	}
	m.access.Unlock()
	if loaded && m.logger != nil {
		m.logger.Debug("entry failover: demoted ", address, " for ", domain, " after handshake failure")
	}
}

// ReportFailure drops a remembered entry that just failed to dial.
func (m *Manager) ReportFailure(domain string, address netip.Addr) {
	domain = strings.ToLower(strings.TrimSuffix(domain, "."))
	if domain == "" {
		return
	}
	address = address.Unmap()
	m.access.Lock()
	if previous, loaded := m.lastGood[domain]; loaded && previous == address {
		delete(m.lastGood, domain)
	}
	m.access.Unlock()
}

func (m *Manager) prune() {
	if m == nil {
		return
	}
	threshold := time.Now().Add(-m.refreshInterval * staleIntervals)
	m.access.Lock()
	defer m.access.Unlock()
	for zone, info := range m.zones {
		for address, stat := range info.addresses {
			if stat.lastSeen.Before(threshold) {
				delete(info.addresses, address)
			}
		}
		for domain, seen := range info.domains {
			if seen.Before(threshold) {
				delete(info.domains, domain)
				delete(m.lastGood, domain)
			}
		}
		if len(info.addresses) == 0 {
			delete(m.zones, zone)
		}
	}
}

func dedupeAddresses(addresses []netip.Addr) []netip.Addr {
	result := make([]netip.Addr, 0, len(addresses))
	for _, address := range addresses {
		address = address.Unmap()
		if !address.IsValid() {
			continue
		}
		if !slices.Contains(result, address) {
			result = append(result, address)
		}
	}
	return result
}

func containsShared(shared []sharedEntry, address netip.Addr) bool {
	for _, entry := range shared {
		if entry.address == address {
			return true
		}
	}
	return false
}

func (m *Manager) zoneAllowed(zone string) bool {
	if len(m.includeZones) > 0 {
		included := false
		for _, suffix := range m.includeZones {
			if strings.HasSuffix(zone, suffix) {
				included = true
				break
			}
		}
		if !included {
			return false
		}
	}
	for _, suffix := range m.excludeZones {
		if strings.HasSuffix(zone, suffix) {
			return false
		}
	}
	return true
}

func baseZone(domain string) string {
	labels := strings.Split(domain, ".")
	if len(labels) <= 2 {
		return domain
	}
	return strings.Join(labels[len(labels)-2:], ".")
}
