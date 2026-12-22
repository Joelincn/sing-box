package outboundquality

import (
	"net"
	"sync/atomic"
	"syscall"
	"time"
)

// Conn wraps the outbound server TCP connection. It records no per-packet data:
// only the connection creation time, and once on Close it reads kernel
// TCP_INFO to get payload bytes and the age of the last data activity.
type Conn struct {
	net.Conn
	manager       *Manager
	tag           string
	createdAt     time.Time
	firstActivity atomic.Int64
	lastActivity  atomic.Int64
	closed        atomic.Bool
}

func NewConn(conn net.Conn, manager *Manager, tag string) net.Conn {
	if manager == nil || tag == "" {
		return conn
	}
	return &Conn{Conn: conn, manager: manager, tag: tag, createdAt: time.Now()}
}

func (c *Conn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.record()
	}
	return c.Conn.Close()
}

func (c *Conn) record() {
	metrics, ok := readTCPInfoMetrics(c.Conn)
	if !ok || metrics.Bytes == 0 {
		return
	}
	activeDuration := c.activeDuration(time.Now(), metrics)
	if activeDuration <= 0 {
		return
	}
	c.manager.Record(c.tag, metrics.Bytes, activeDuration)
}

func (c *Conn) activeDuration(now time.Time, metrics tcpInfoMetrics) time.Duration {
	if active, ok := c.platformActiveDuration(); ok {
		return active
	}
	uptime := now.Sub(c.createdAt)
	if uptime <= 0 {
		return 0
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
	activeDuration := uptime
	if lastActivityAge >= 0 {
		activeDuration -= lastActivityAge
	}
	if activeDuration < 0 {
		return 0
	}
	return activeDuration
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
