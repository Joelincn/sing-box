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
	t.Cleanup(func() { _ = manager.Close() })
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

func TestConnPeriodicSampleAndCloseDoesNotDuplicate(t *testing.T) {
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
	t.Cleanup(func() { _ = manager.Close() })
	conn := NewConn(rawConn, manager, "node-a").(*Conn)
	payload := make([]byte, 1024*1024)
	if _, err = conn.Write(payload); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	now := time.Now()
	conn.sampleAccess.Lock()
	conn.createdAt = now.Add(-20 * time.Second)
	conn.sampleBaseTime = conn.createdAt
	conn.lastTickTime = conn.createdAt
	conn.sampleAccess.Unlock()
	// The first active tick after creation can contain leading idle time, so it
	// must only establish a fresh baseline instead of recording a slow sample.
	conn.periodicSample()
	_, count := manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
	if count != 0 {
		t.Fatalf("first active tick should not record a sample, got %d", count)
	}
	// Simulate a continuous active interval following the baseline tick.
	if _, err = conn.Write(payload); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	now = time.Now()
	conn.sampleAccess.Lock()
	conn.sampleBaseTime = now.Add(-10 * time.Second)
	conn.lastTickTime = conn.sampleBaseTime
	conn.sampleAccess.Unlock()
	conn.periodicSample()
	_, count = manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
	if count != 1 {
		t.Fatalf("periodic samples = %d, want 1", count)
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	_, count = manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
	if count != 1 {
		t.Fatalf("samples after close = %d, want 1 (no duplicate)", count)
	}
}

func TestManagerPeriodicSamplerLifecycle(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	manager := NewManager()
	defer manager.Close()
	manager.sampleInterval = time.Hour
	conn := NewConn(client, manager, "node-a")
	manager.activeAccess.Lock()
	started := len(manager.active) == 1 && manager.sampleStop != nil
	manager.activeAccess.Unlock()
	if !started {
		t.Fatal("periodic sampler did not start with active connection")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	manager.activeAccess.Lock()
	stopped := len(manager.active) == 0 && manager.sampleStop == nil
	manager.activeAccess.Unlock()
	if !stopped {
		t.Fatal("periodic sampler did not stop after last connection closed")
	}
}

func TestManagerPeriodicTickerRecordsLongConnection(t *testing.T) {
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
	manager.sampleInterval = 200 * time.Millisecond
	t.Cleanup(func() { _ = manager.Close() })
	conn := NewConn(rawConn, manager, "node-a").(*Conn)
	conn.sampleAccess.Lock()
	conn.createdAt = time.Now().Add(-3 * time.Second)
	conn.sampleBaseTime = conn.createdAt
	conn.lastTickTime = conn.createdAt
	conn.sampleAccess.Unlock()
	payload := make([]byte, 256*1024)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err = conn.Write(payload); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		_, count := manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
		if count > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("periodic ticker did not record a long-lived sample")
		}
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConnCloseAfterIdleTickBurstDoesNotRecordSlowSample(t *testing.T) {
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
	t.Cleanup(func() { _ = manager.Close() })
	conn := NewConn(rawConn, manager, "node-a").(*Conn)
	// Establish a baseline with one active tick, then observe an idle tick.
	if _, err = conn.Write([]byte("warmup")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	now := time.Now()
	conn.sampleAccess.Lock()
	conn.createdAt = now.Add(-30 * time.Second)
	conn.sampleBaseTime = conn.createdAt
	conn.lastTickTime = conn.createdAt
	conn.sampleAccess.Unlock()
	conn.periodicSample()
	conn.periodicSample()
	// Simulate 10s of idle between the idle tick and a late burst followed by
	// close without another periodic tick. The close sample must not record a
	// slow goodput sample including that idle gap.
	conn.sampleAccess.Lock()
	conn.sampleBaseTime = time.Now().Add(-10 * time.Second)
	conn.sampleAccess.Unlock()
	burst := make([]byte, 1024*1024)
	if _, err = conn.Write(burst); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	_, count := manager.Stats("node-a", time.Now(), time.Minute, 64*1024, 100*time.Millisecond)
	if count != 0 {
		t.Fatalf("close after idle tick recorded %d sample(s), want 0", count)
	}
}
