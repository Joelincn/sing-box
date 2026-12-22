//go:build !windows

package outboundquality

import "time"

func (c *Conn) platformActiveDuration() (time.Duration, bool) {
	return 0, false
}
