package group

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/outboundquality"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/service"
)

const (
	defaultQualityMinGoodputMbps    = 5.0
	defaultQualityRelativeFloor     = 0.35
	defaultQualityWindow            = 15 * time.Minute
	defaultQualityMinSamples        = 3
	defaultQualityMinSampleBytes    = 512 * 1024
	defaultQualityMinSampleDuration = 2 * time.Second
	// qualityCacheTTL bounds how long a cached degraded set can survive
	// without re-evaluating the sliding sample window.
	qualityCacheTTL = time.Second
)

// qualityFilter evaluates passive per-leaf throughput samples into a degraded
// set for group selection. A node is only degraded when it has enough recent
// samples and falls below an absolute floor or the group-relative floor; nodes
// without samples are unknown and never degraded.
type qualityFilter struct {
	manager           *outboundquality.Manager
	minGoodputMbps    float64
	relativeFloor     float64
	window            time.Duration
	minSamples        int
	minSampleBytes    uint64
	minSampleDuration time.Duration

	access         sync.Mutex
	cacheValid     bool
	cacheVersion   uint64
	cacheExpiresAt time.Time
	cacheTags      []string
	cacheDegraded  map[string]bool
}

func newQualityFilter(ctx context.Context, options *option.GroupQualityOptions) *qualityFilter {
	if options == nil || !options.Enabled {
		return nil
	}
	manager := service.FromContext[*outboundquality.Manager](ctx)
	if manager == nil {
		return nil
	}
	filter := &qualityFilter{
		manager:           manager,
		minGoodputMbps:    defaultQualityMinGoodputMbps,
		relativeFloor:     defaultQualityRelativeFloor,
		window:            defaultQualityWindow,
		minSamples:        defaultQualityMinSamples,
		minSampleBytes:    defaultQualityMinSampleBytes,
		minSampleDuration: defaultQualityMinSampleDuration,
	}
	if options.MinGoodputMbps != nil {
		filter.minGoodputMbps = *options.MinGoodputMbps
	}
	if options.RelativeFloor != nil {
		filter.relativeFloor = *options.RelativeFloor
	}
	if options.Window > 0 {
		filter.window = time.Duration(options.Window)
	}
	if options.MinSamples > 0 {
		filter.minSamples = options.MinSamples
	}
	if options.MinSampleBytes > 0 {
		filter.minSampleBytes = options.MinSampleBytes
	}
	if options.MinSampleDuration > 0 {
		filter.minSampleDuration = time.Duration(options.MinSampleDuration)
	}
	if filter.minSamples < 1 {
		filter.minSamples = 1
	}
	return filter
}

func (q *qualityFilter) Enabled() bool {
	return q != nil && q.manager != nil
}

// degradedSet returns leaf tags whose passive median goodput is below the
// configured thresholds. Nested groups are intentionally skipped here because
// their own selection already applies leaf quality. The result is cached until
// a new sample arrives, the member list changes, or the short cache TTL
// expires so sliding-window expirations are respected on idle groups too.
func (q *qualityFilter) degradedSet(members []adapter.Outbound) map[string]bool {
	if !q.Enabled() {
		return nil
	}
	now := time.Now()
	version := q.manager.Version()
	q.access.Lock()
	defer q.access.Unlock()
	if q.cacheValid && q.cacheVersion == version && now.Before(q.cacheExpiresAt) && sameMemberTags(q.cacheTags, members) {
		return q.cacheDegraded
	}
	degraded := q.computeDegradedSet(members)
	tags := make([]string, len(members))
	for i, member := range members {
		if member != nil {
			tags[i] = member.Tag()
		}
	}
	q.cacheValid = true
	q.cacheVersion = version
	q.cacheExpiresAt = now.Add(qualityCacheTTL)
	q.cacheTags = tags
	q.cacheDegraded = degraded
	return degraded
}

func sameMemberTags(cachedTags []string, members []adapter.Outbound) bool {
	if len(cachedTags) != len(members) {
		return false
	}
	for i, member := range members {
		if member == nil {
			if cachedTags[i] != "" {
				return false
			}
		} else if cachedTags[i] != member.Tag() {
			return false
		}
	}
	return true
}

func (q *qualityFilter) computeDegradedSet(members []adapter.Outbound) map[string]bool {
	now := time.Now()
	rates := make(map[string]float64)
	for _, member := range members {
		if member == nil || !isDirectLeafForHealth(member) {
			continue
		}
		median, count := q.manager.Stats(member.Tag(), now, q.window, q.minSampleBytes, q.minSampleDuration)
		if count < q.minSamples || median <= 0 {
			continue
		}
		rates[member.Tag()] = median
	}
	if len(rates) == 0 {
		return nil
	}
	values := make([]float64, 0, len(rates))
	for _, rate := range rates {
		values = append(values, rate)
	}
	sort.Float64s(values)
	mid := len(values) / 2
	groupMedian := values[mid]
	if len(values)%2 == 0 {
		groupMedian = (values[mid-1] + values[mid]) / 2
	}
	degraded := make(map[string]bool)
	for tag, rate := range rates {
		bad := false
		if q.minGoodputMbps > 0 && rate < q.minGoodputMbps {
			bad = true
		}
		if q.relativeFloor > 0 && groupMedian > 0 && rate < groupMedian*q.relativeFloor {
			bad = true
		}
		if bad {
			degraded[tag] = true
		}
	}
	if len(degraded) == 0 {
		return nil
	}
	return degraded
}

func (q *qualityFilter) addListener(fn func(tag string)) uint64 {
	if !q.Enabled() || fn == nil {
		return 0
	}
	return q.manager.AddListener(fn)
}

func (q *qualityFilter) removeListener(id uint64) {
	if q.Enabled() {
		q.manager.RemoveListener(id)
	}
}
