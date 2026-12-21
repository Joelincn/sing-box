package outboundquality

import (
	"net"
	"sync/atomic"
	"syscall"
	"time"
)

// Conn wraps the outbound server TCP connection. It only records first/last
// payload activity timestamps (two atomics per Read/Write call, no per-byte
// counting) and reads kernel TCP_INFO once on Close before delegating to the
// underlying connection.
type Conn struct {
	net.Conn
	manager       *Manager
	tag           string
	firstActivity atomic.Int64
	lastActivity  atomic.Int64
	closed        atomic.Bool
}

func NewConn(conn net.Conn, manager *Manager, tag string) net.Conn {
	if manager == nil || tag == "" {
		return conn
	}
	return &Conn{Conn: conn, manager: manager, tag: tag}
}

func (c *Conn) touch() {
	now := time.Now().UnixNano()
	c.lastActivity.Store(now)
	c.firstActivity.CompareAndSwap(0, now)
}

func (c *Conn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.touch()
	}
	return n, err
}

func (c *Conn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.touch()
	}
	return n, err
}

func (c *Conn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.record()
	}
	return c.Conn.Close()
}

func (c *Conn) record() {
	first := c.firstActivity.Load()
	last := c.lastActivity.Load()
	if first == 0 || last <= first {
		return
	}
	duration := time.Duration(last - first)
	bytes, ok := tcpInfoBytes(c.Conn)
	if !ok || bytes == 0 {
		return
	}
	c.manager.Record(c.tag, bytes, duration)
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
