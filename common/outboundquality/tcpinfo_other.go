//go:build !linux && !android && !windows

package outboundquality

import (
	"net"
	"time"
)

type tcpInfoMetrics struct {
	Bytes           uint64
	LastDataSentAge time.Duration
	LastDataRecvAge time.Duration
}

func readTCPInfoMetrics(conn net.Conn) (tcpInfoMetrics, bool) {
	return tcpInfoMetrics{}, false
}
