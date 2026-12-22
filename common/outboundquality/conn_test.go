package outboundquality

import (
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

func TestConnRecordsTCPInfoOnClose(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "android" && runtime.GOOS != "windows" {
		t.Skip("TCP_INFO is not supported on this platform")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(io.Discard, conn)
	}()
	rawConn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	manager := NewManager()
	conn := NewConn(rawConn, manager, "node-a")
	payload := make([]byte, 128*1024)
	for i := 0; i < 10; i++ {
		if _, err = conn.Write(payload); err != nil {
			t.Fatal(err)
		}
		time.Sleep(80 * time.Millisecond)
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	median, count := manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
	if count != 1 {
		t.Fatalf("recorded samples = %d, want 1", count)
	}
	if median <= 0 {
		t.Fatalf("median goodput = %v, want > 0", median)
	}
}

func TestConnActiveDurationSubtractsTrailingIdle(t *testing.T) {
	now := time.Now()
	conn := &Conn{createdAt: now.Add(-10 * time.Second)}
	if got := conn.activeDuration(now, tcpInfoMetrics{
		LastDataSentAge: 10 * time.Second,
		LastDataRecvAge: 9 * time.Second,
	}); got != time.Second {
		t.Fatalf("active duration = %v, want 1s", got)
	}
	// A download with a request sent at connect time and data arriving until
	// close should stay near the full connection uptime.
	if got := conn.activeDuration(now, tcpInfoMetrics{
		LastDataSentAge: 10 * time.Second,
		LastDataRecvAge: 20 * time.Millisecond,
	}); got < 9*time.Second || got > 10*time.Second {
		t.Fatalf("active duration = %v, want ~9.98s", got)
	}
	// Unset/overflowed kernel timestamp is ignored.
	if got := conn.activeDuration(now, tcpInfoMetrics{
		LastDataSentAge: 20 * 24 * time.Hour,
		LastDataRecvAge: 0,
	}); got != 10*time.Second {
		t.Fatalf("active duration = %v, want 10s", got)
	}
}
