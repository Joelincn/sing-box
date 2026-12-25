package outboundquality

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// maxSamplesPerTag bounds the per-outbound sample ring. With the default
	// 15m window, 128 samples also cover periodic 10s samples for >20m.
	maxSamplesPerTag = 128
	// preferredSampleBytes and preferredSampleDuration match the default group
	// thresholds. Sub-threshold samples stay eligible for custom lower
	// thresholds but never evict samples that meet the default thresholds.
	preferredSampleBytes    = 512 * 1024
	preferredSampleDuration = 2 * time.Second
	// defaultPeriodicSampleInterval controls how often long-lived connections
	// are checked for incremental TCP_INFO throughput samples.
	defaultPeriodicSampleInterval = 10 * time.Second
)

type sample struct {
	time     time.Time
	bytes    uint64
	duration time.Duration
}

// Manager collects passive per-outbound TCP goodput samples and exposes them
// to group routing decisions. It never touches the data path or per packet
// counters: samples are recorded from kernel TCP_INFO on connection close, and
// long-lived connections are additionally sampled at a low frequency using
// cumulative byte deltas (covering multiplexed transports such as Mieru).
type Manager struct {
	access         sync.RWMutex
	samples        map[string][]sample
	listeners      map[uint64]func(tag string)
	nextListenerID uint64
	version        atomic.Uint64

	activeAccess   sync.Mutex
	active         map[*Conn]struct{}
	sampleInterval time.Duration
	sampleTicker   *time.Ticker
	sampleStop     chan struct{}
}

func NewManager() *Manager {
	return &Manager{
		samples:        make(map[string][]sample),
		listeners:      make(map[uint64]func(string)),
		active:         make(map[*Conn]struct{}),
		sampleInterval: defaultPeriodicSampleInterval,
	}
}

// Record stores one completed sample. Small or short connections are ignored
// here to keep the ring for meaningful transfers only; groups can still apply
// stricter thresholds when querying.
func (m *Manager) Record(tag string, bytes uint64, duration time.Duration) {
	if m == nil || tag == "" || bytes < 64*1024 || duration < 500*time.Millisecond {
		return
	}
	now := time.Now()
	m.access.Lock()
	list := m.samples[tag]
	list = appendSampleRing(list, sample{time: now, bytes: bytes, duration: duration})
	m.samples[tag] = list
	m.version.Add(1)
	if len(m.listeners) > 0 {
		listeners := make([]func(string), 0, len(m.listeners))
		for _, fn := range m.listeners {
			listeners = append(listeners, fn)
		}
		m.access.Unlock()
		for _, fn := range listeners {
			fn(tag)
		}
		return
	}
	m.access.Unlock()
}

func appendSampleRing(list []sample, next sample) []sample {
	if len(list) < maxSamplesPerTag {
		return append(list, next)
	}
	evict := -1
	for i, existing := range list {
		if existing.bytes < preferredSampleBytes || existing.duration < preferredSampleDuration {
			evict = i
			break
		}
	}
	if evict < 0 {
		if next.bytes < preferredSampleBytes || next.duration < preferredSampleDuration {
			// Keep the ring of preferred samples intact.
			return list
		}
		evict = 0
	}
	list = append(list[:evict], list[evict+1:]...)
	return append(list, next)
}

func (m *Manager) registerConn(c *Conn) {
	if m == nil || c == nil {
		return
	}
	m.activeAccess.Lock()
	if m.active == nil {
		m.active = make(map[*Conn]struct{})
	}
	m.active[c] = struct{}{}
	if m.sampleTicker == nil {
		interval := m.sampleInterval
		if interval <= 0 {
			interval = defaultPeriodicSampleInterval
		}
		ticker := time.NewTicker(interval)
		stop := make(chan struct{})
		m.sampleTicker = ticker
		m.sampleStop = stop
		go m.periodicLoop(ticker, stop)
	}
	m.activeAccess.Unlock()
}

func (m *Manager) unregisterConn(c *Conn) {
	if m == nil || c == nil {
		return
	}
	m.activeAccess.Lock()
	delete(m.active, c)
	if len(m.active) == 0 && m.sampleStop != nil {
		close(m.sampleStop)
		m.sampleStop = nil
		if m.sampleTicker != nil {
			m.sampleTicker.Stop()
			m.sampleTicker = nil
		}
	}
	m.activeAccess.Unlock()
}

func (m *Manager) periodicLoop(ticker *time.Ticker, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			m.sampleActiveConnections()
		}
	}
}

func (m *Manager) sampleActiveConnections() {
	m.activeAccess.Lock()
	if len(m.active) == 0 {
		m.activeAccess.Unlock()
		return
	}
	conns := make([]*Conn, 0, len(m.active))
	for c := range m.active {
		conns = append(conns, c)
	}
	m.activeAccess.Unlock()
	for _, c := range conns {
		c.periodicSample()
	}
}

// Close stops the periodic sampler. It is optional for process-lifetime
// usage and primarily useful for tests and orderly shutdown.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.activeAccess.Lock()
	if m.sampleStop != nil {
		close(m.sampleStop)
		m.sampleStop = nil
	}
	if m.sampleTicker != nil {
		m.sampleTicker.Stop()
		m.sampleTicker = nil
	}
	m.activeAccess.Unlock()
	return nil
}

// Version increases whenever a sample is recorded. Group filters use it to
// invalidate their cached degraded sets without polling every sample.
func (m *Manager) Version() uint64 {
	if m == nil {
		return 0
	}
	return m.version.Load()
}

// Stats returns the median goodput in Mbps and the number of qualifying
// samples inside the window. Samples below minBytes or minDuration are ignored,
// so tiny API requests and idle keep-alive connections do not skew results.
func (m *Manager) Stats(tag string, now time.Time, window time.Duration, minBytes uint64, minDuration time.Duration) (float64, int) {
	if m == nil || tag == "" {
		return 0, 0
	}
	m.access.RLock()
	list := m.samples[tag]
	rates := make([]float64, 0, len(list))
	windowStart := now.Add(-window)
	for _, s := range list {
		if s.time.Before(windowStart) {
			continue
		}
		if s.bytes < minBytes || s.duration < minDuration {
			continue
		}
		rates = append(rates, float64(s.bytes)*8/s.duration.Seconds()/1e6)
	}
	m.access.RUnlock()
	if len(rates) == 0 {
		return 0, 0
	}
	sort.Float64s(rates)
	mid := len(rates) / 2
	median := rates[mid]
	if len(rates)%2 == 0 {
		median = (rates[mid-1] + rates[mid]) / 2
	}
	return median, len(rates)
}

// AddListener registers a callback invoked whenever a sample is recorded.
// Callbacks run outside the manager lock and must not block.
func (m *Manager) AddListener(fn func(tag string)) uint64 {
	if m == nil || fn == nil {
		return 0
	}
	m.access.Lock()
	defer m.access.Unlock()
	m.nextListenerID++
	id := m.nextListenerID
	m.listeners[id] = fn
	return id
}

func (m *Manager) RemoveListener(id uint64) {
	if m == nil || id == 0 {
		return
	}
	m.access.Lock()
	delete(m.listeners, id)
	m.access.Unlock()
}
