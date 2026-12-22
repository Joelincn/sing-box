//go:build windows

package outboundquality

import "time"

// Read and Write record only the last activity timestamp. Windows has no
// Linux-style last-data TCP_INFO ages, so trailing idle time is derived from
// the wrapper activity timestamp instead.
func (c *Conn) touch() {
	c.lastActivity.Store(time.Now().UnixNano())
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

func (c *Conn) platformLastActivity() (time.Time, bool) {
	last := c.lastActivity.Load()
	if last <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, last), true
}
