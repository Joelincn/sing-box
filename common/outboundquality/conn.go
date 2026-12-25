package outboundquality

import (
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// periodicSampleMinBytes keeps periodic long-connection samples aligned with
	// the default group minimum sample size. Slow streams accumulate across
	// ticks instead of being discarded until enough bytes have moved.
	periodicSampleMinBytes = 512 * 1024
	// periodicSampleMinDuration is a sanity floor for a periodic sample.
	periodicSampleMinDuration = 2 * time.Second
	// periodicIdleResetTimeout prevents long idle gaps from being counted as
	// transfer time when a connection becomes active again later.
	periodicIdleResetTimeout = 20 * time.Second
)

// Conn wraps the outbound server TCP connection. It records no per-packet data:
// short connections are sampled once on Close from kernel TCP_INFO, while long
// connections are also sampled periodically by the Manager using TCP_INFO byte
// deltas. This covers multiplexed transports (for example Mieru underlays) that
// keep one outer TCP connection alive across many user sessions.
type Conn struct {
	net.Conn
	manager      *Manager
	tag          string
	createdAt    time.Time
	lastActivity atomic.Int64
	closed       atomic.Bool

	sampleAccess    sync.Mutex
	sampleBaseBytes uint64
	sampleBaseTime  time.Time
	lastTickBytes   uint64
	lastTickTime    time.Time
	lastTickActive  bool
	hadTick         bool
}

func NewConn(conn net.Conn, manager *Manager, tag string) net.Conn {
	if manager == nil || tag == "" {
		return conn
	}
	now := time.Now()
	c := &Conn{
		Conn:           conn,
		manager:        manager,
		tag:            tag,
		createdAt:      now,
		sampleBaseTime: now,
		lastTickTime:   now,
	}
	manager.registerConn(c)
	return c
}

func (c *Conn) Close() error {
	if !c.closed.Swap(true) {
		c.sampleAccess.Lock()
		c.recordFinalLocked()
		c.sampleAccess.Unlock()
		c.manager.unregisterConn(c)
	}
	return c.Conn.Close()
}

// recordFinalLocked records only the bytes not already reported by periodic
// samples. This avoids double counting long-lived connections while preserving
// the original close-time sampling for short connections.
func (c *Conn) recordFinalLocked() {
	if c.hadTick {
		// Long-lived connections are sampled by the periodic ticker. Their close
		// tail may follow an idle gap whose leading edge is unknown, so avoid a
		// potentially slow close-time sample; periodic active ticks already cover
		// meaningful traffic.
		return
	}
	metrics, ok := readTCPInfoMetrics(c.Conn)
	if !ok || metrics.Bytes == 0 {
		return
	}
	if metrics.Bytes < c.sampleBaseBytes {
		// Counter reset or a replaced baseline: fall back to the whole socket.
		c.sampleBaseBytes = 0
		c.sampleBaseTime = c.createdAt
	}
	deltaBytes := metrics.Bytes - c.sampleBaseBytes
	if deltaBytes == 0 {
		return
	}
	now := time.Now()
	start, end, ok := c.activeWindow(now, metrics)
	if !ok {
		return
	}
	sampleStart := c.sampleBaseTime
	if sampleStart.Before(start) {
		sampleStart = start
	}
	if !end.After(sampleStart) {
		return
	}
	activeDuration := end.Sub(sampleStart)
	if activeDuration <= 0 {
		return
	}
	c.manager.Record(c.tag, deltaBytes, activeDuration)
	c.sampleBaseBytes = metrics.Bytes
	c.sampleBaseTime = now
}

func (c *Conn) periodicSample() {
	if c.closed.Load() {
		return
	}
	c.sampleAccess.Lock()
	defer c.sampleAccess.Unlock()
	if c.closed.Load() {
		return
	}
	c.periodicSampleAt(time.Now())
}

// periodicSampleAt records the byte delta since the previous baseline once it
// is large enough. Idle connections produce no sample and reset their baseline;
// slow active streams accumulate bytes across ticks so their measured goodput
// stays accurate.
func (c *Conn) periodicSampleAt(now time.Time) {
	if now.Sub(c.createdAt) < periodicSampleMinDuration {
		return
	}
	if c.closed.Load() {
		return
	}
	c.hadTick = true
	metrics, ok := readTCPInfoMetrics(c.Conn)
	if !ok {
		return
	}
	if metrics.Bytes < c.sampleBaseBytes || metrics.Bytes < c.lastTickBytes {
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickBytes = metrics.Bytes
		c.lastTickTime = now
		c.lastTickActive = false
		return
	}
	if metrics.Bytes == c.lastTickBytes {
		// No bytes moved since the previous tick: reset the baseline so an
		// idle interval is not counted against a later active burst.
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickBytes = metrics.Bytes
		c.lastTickTime = now
		c.lastTickActive = false
		return
	}
	c.lastTickBytes = metrics.Bytes
	_, end, hasActivity := c.activeWindow(now, metrics)
	if !hasActivity || !end.After(c.lastTickTime) {
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickTime = now
		c.lastTickActive = false
		return
	}
	if !c.lastTickActive {
		// First active tick after creation or an idle interval. We cannot tell
		// when within this interval the activity began, so discard this interval
		// and start a fresh baseline instead of counting leading idle time.
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickTime = now
		c.lastTickActive = true
		return
	}
	deltaBytes := metrics.Bytes - c.sampleBaseBytes
	if deltaBytes < 0 {
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickTime = now
		c.lastTickActive = false
		return
	}
	activeDuration := end.Sub(c.sampleBaseTime)
	if activeDuration <= 0 {
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
		c.lastTickTime = now
		c.lastTickActive = false
		return
	}
	if deltaBytes >= periodicSampleMinBytes && activeDuration >= periodicSampleMinDuration {
		c.manager.Record(c.tag, deltaBytes, activeDuration)
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
	} else if deltaBytes == 0 || now.Sub(end) > periodicIdleResetTimeout {
		c.sampleBaseBytes = metrics.Bytes
		c.sampleBaseTime = now
	}
	c.lastTickTime = now
	c.lastTickActive = true
}

func (c *Conn) activeDuration(now time.Time, metrics tcpInfoMetrics) time.Duration {
	start, end, ok := c.activeWindow(now, metrics)
	if !ok {
		return 0
	}
	return end.Sub(start)
}

// activeWindow returns the connection start and the time of its last known
// data activity. Linux/Android use TCP_INFO last-data ages to remove trailing
// idle time; Windows uses the wrapper Read/Write activity timestamp.
func (c *Conn) activeWindow(now time.Time, metrics tcpInfoMetrics) (time.Time, time.Time, bool) {
	if last, ok := c.platformLastActivity(); ok {
		if last.After(c.createdAt) {
			return c.createdAt, last, true
		}
		return time.Time{}, time.Time{}, false
	}
	uptime := now.Sub(c.createdAt)
	if uptime <= 0 {
		return time.Time{}, time.Time{}, false
	}
	// Last_data_sent / Last_data_recv are milliseconds since last data in
	// either direction. Ignore a stale field that cannot belong to this
	// connection (e.g. an unset kernel timestamp), and use the more recent
	// direction to subtract trailing idle time.
	const timestampTolerance = time.Second
	lastActivityAge := time.Duration(-1)
	for _, age := range []time.Duration{metrics.LastDataSentAge, metrics.LastDataRecvAge} {
		if age < 0 || age > uptime+timestampTolerance {
			continue
		}
		if lastActivityAge < 0 || age < lastActivityAge {
			lastActivityAge = age
		}
	}
	if lastActivityAge >= 0 {
		end := now.Add(-lastActivityAge)
		if end.After(c.createdAt) {
			return c.createdAt, end, true
		}
		return time.Time{}, time.Time{}, false
	}
	return c.createdAt, now, true
}

// Preserve the sing-box upstream unwrapping chain so TLS/transport wrappers
// and the splice fast path can still reach the raw TCP connection.
func (c *Conn) ReaderReplaceable() bool {
	return true
}

func (c *Conn) UpstreamReader() any {
	return c.Conn
}

func (c *Conn) WriterReplaceable() bool {
	return true
}

func (c *Conn) UpstreamWriter() any {
	return c.Conn
}

func (c *Conn) SyscallConn() (syscall.RawConn, error) {
	if sc, loaded := c.Conn.(syscall.Conn); loaded {
		return sc.SyscallConn()
	}
	return nil, syscall.EINVAL
}

func (c *Conn) CloseRead() error {
	if conn, loaded := c.Conn.(interface{ CloseRead() error }); loaded {
		return conn.CloseRead()
	}
	return nil
}

func (c *Conn) CloseWrite() error {
	if conn, loaded := c.Conn.(interface{ CloseWrite() error }); loaded {
		return conn.CloseWrite()
	}
	return nil
}
