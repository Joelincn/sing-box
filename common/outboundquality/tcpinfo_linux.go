//go:build linux || android

package outboundquality

import (
	"net"
	"syscall"
	"time"

	N "github.com/sagernet/sing/common/network"
	"golang.org/x/sys/unix"
)

type tcpInfoMetrics struct {
	// Bytes is the kernel-reported payload bytes (both directions).
	Bytes uint64
	// LastDataSentAge and LastDataRecvAge are elapsed times since the last
	// data segment was sent or received, as reported by TCP_INFO.
	LastDataSentAge time.Duration
	LastDataRecvAge time.Duration
}

// tcpInfoMetrics reads the kernel TCP_INFO once. bytes_acked/bytes_received
// count stream bytes without a per-byte data-path counter, and the last data
// ages let us subtract trailing idle time so keep-alive connections do not
// look slow.
func readTCPInfoMetrics(conn net.Conn) (tcpInfoMetrics, bool) {
	var syscallConn syscall.Conn
	if sc, loaded := conn.(syscall.Conn); loaded {
		syscallConn = sc
	} else if tcpConn, loaded := N.CastWriter[*net.TCPConn](conn); loaded {
		syscallConn = tcpConn
	}
	if syscallConn == nil {
		return tcpInfoMetrics{}, false
	}
	rawConn, err := syscallConn.SyscallConn()
	if err != nil {
		return tcpInfoMetrics{}, false
	}
	var (
		metrics tcpInfoMetrics
		ok      bool
	)
	controlErr := rawConn.Control(func(fd uintptr) {
		info, infoErr := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if infoErr != nil || info == nil {
			return
		}
		metrics = tcpInfoMetrics{
			Bytes:           info.Bytes_acked + info.Bytes_received,
			LastDataSentAge: time.Duration(info.Last_data_sent) * time.Millisecond,
			LastDataRecvAge: time.Duration(info.Last_data_recv) * time.Millisecond,
		}
		ok = true
	})
	if controlErr != nil {
		return tcpInfoMetrics{}, false
	}
	return metrics, ok
}
