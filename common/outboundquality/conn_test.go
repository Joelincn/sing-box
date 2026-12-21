package outboundquality

import (
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

func TestConnRecordsTCPInfoOnClose(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "android" {
		t.Skip("TCP_INFO is Linux only")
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
		time.Sleep(60 * time.Millisecond)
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
