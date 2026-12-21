//go:build linux || android

package outboundquality

import (
	"net"
	"syscall"

	N "github.com/sagernet/sing/common/network"
	"golang.org/x/sys/unix"
)

// tcpInfoBytes returns the kernel-reported payload bytes (both directions) of
// the TCP socket. bytes_acked/bytes_received count stream bytes, so this is a
// good measure of sustained link throughput without a per-byte data-path
// counter.
func tcpInfoBytes(conn net.Conn) (uint64, bool) {
	var syscallConn syscall.Conn
	if sc, loaded := conn.(syscall.Conn); loaded {
		syscallConn = sc
	} else if tcpConn, loaded := N.CastWriter[*net.TCPConn](conn); loaded {
		syscallConn = tcpConn
	}
	if syscallConn == nil {
		return 0, false
	}
	rawConn, err := syscallConn.SyscallConn()
	if err != nil {
		return 0, false
	}
	var (
		bytes uint64
		ok    bool
	)
	controlErr := rawConn.Control(func(fd uintptr) {
		info, infoErr := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if infoErr != nil || info == nil {
			return
		}
		bytes = info.Bytes_acked + info.Bytes_received
		ok = true
	})
	if controlErr != nil {
		return 0, false
	}
	return bytes, ok
}
