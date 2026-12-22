//go:build windows

package outboundquality

import (
	"time"
)

// Read and Write record only first/last activity timestamps. Windows has no
// Linux-style last-data TCP_INFO ages, so the active window is measured from
// the first to the last payload operation observed on the wrapper.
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

func (c *Conn) platformActiveDuration() (time.Duration, bool) {
	first := c.firstActivity.Load()
	last := c.lastActivity.Load()
	if first == 0 || last <= first {
		return 0, false
	}
	return time.Duration(last - first), true
}
