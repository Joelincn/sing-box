//go:build !windows

package outboundquality

import "time"

func (c *Conn) platformLastActivity() (time.Time, bool) {
	return time.Time{}, false
}
