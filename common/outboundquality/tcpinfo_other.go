//go:build !linux && !android

package outboundquality

import "net"

func tcpInfoBytes(conn net.Conn) (uint64, bool) {
	return 0, false
}
