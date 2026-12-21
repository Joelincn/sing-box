package outboundquality

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// maxSamplesPerTag bounds the per-outbound sample ring. Quality decision only
// needs a recent, small sample set; older samples are dropped as the window
// advances anyway.
const maxSamplesPerTag = 32

type sample struct {
	time     time.Time
	bytes    uint64
	duration time.Duration
}

// Manager collects passive per-outbound TCP goodput samples and exposes them
// to group routing decisions. It never touches the data path or per packet
// counters: samples are recorded once per connection close from kernel
// TCP_INFO.
type Manager struct {
	access         sync.RWMutex
	samples        map[string][]sample
	listeners      map[uint64]func(tag string)
	nextListenerID uint64
	version        atomic.Uint64
}

func NewManager() *Manager {
	return &Manager{
		samples:   make(map[string][]sample),
		listeners: make(map[uint64]func(string)),
	}
}

// Record stores one completed connection sample. Small or short connections
// are ignored here to keep the ring for meaningful transfers only; groups can
// still apply stricter thresholds when querying.
func (m *Manager) Record(tag string, bytes uint64, duration time.Duration) {
	if m == nil || tag == "" || bytes < 64*1024 || duration < 500*time.Millisecond {
		return
	}
	now := time.Now()
	m.access.Lock()
	list := m.samples[tag]
	if len(list) >= maxSamplesPerTag {
		copy(list, list[1:])
		list = list[:maxSamplesPerTag-1]
	}
	list = append(list, sample{time: now, bytes: bytes, duration: duration})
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
