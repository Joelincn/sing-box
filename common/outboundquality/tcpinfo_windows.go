//go:build windows

package outboundquality

import (
	"net"
	"syscall"
	"time"
	"unsafe"

	N "github.com/sagernet/sing/common/network"
	"golang.org/x/sys/windows"
)

// SIO_TCP_INFO = _WSAIOW(IOC_VENDOR, 39), as defined by mstcpip.h.
const sioTCPInfo = syscall.IOC_INOUT | syscall.IOC_VENDOR | 39

// tcpInfoV0 mirrors the Windows TCP_INFO_v0 structure from mstcpip.h.
// Fields after TimestampsEnabled keep C's natural alignment (size 88).
type tcpInfoV0 struct {
	State             uint32
	Mss               uint32
	ConnectionTimeMs  uint64
	TimestampsEnabled uint8
	RttUs             uint32
	MinRttUs          uint32
	BytesInFlight     uint32
	Cwnd              uint32
	SndWnd            uint32
	RcvWnd            uint32
	RcvBuf            uint32
	BytesOut          uint64
	BytesIn           uint64
	BytesReordered    uint32
	BytesRetrans      uint32
	FastRetrans       uint32
	DupAcksIn         uint32
	TimeoutEpisodes   uint32
	SynRetrans        uint8
}

type tcpInfoMetrics struct {
	Bytes           uint64
	LastDataSentAge time.Duration
	LastDataRecvAge time.Duration
}

// readTCPInfoMetrics queries SIO_TCP_INFO once for the socket. Windows 10
// 1703+ / Windows 11 supports this without elevation. TCP_INFO_v0 exposes
// cumulative BytesIn/BytesOut but no last-data age; conn_windows.go tracks
// active duration from wrapper Read/Write activity instead.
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
		version := uint32(0)
		var info tcpInfoV0
		var bytesReturned uint32
		ioctlErr := windows.WSAIoctl(
			windows.Handle(fd),
			sioTCPInfo,
			(*byte)(unsafe.Pointer(&version)),
			uint32(unsafe.Sizeof(version)),
			(*byte)(unsafe.Pointer(&info)),
			uint32(unsafe.Sizeof(info)),
			&bytesReturned,
			nil,
			0,
		)
		if ioctlErr != nil {
			return
		}
		metrics = tcpInfoMetrics{
			Bytes: info.BytesIn + info.BytesOut,
		}
		ok = true
	})
	if controlErr != nil {
		return tcpInfoMetrics{}, false
	}
	return metrics, ok
}
