//go:build windows

package outboundquality

import (
	"testing"
	"unsafe"
)

func TestTCPInfoV0Layout(t *testing.T) {
	if size := unsafe.Sizeof(tcpInfoV0{}); size != 88 {
		t.Fatalf("sizeof(TCP_INFO_v0) = %d, want 88", size)
	}
	if offset := unsafe.Offsetof(tcpInfoV0{}.BytesOut); offset != 48 {
		t.Fatalf("offsetof(BytesOut) = %d, want 48", offset)
	}
	if offset := unsafe.Offsetof(tcpInfoV0{}.BytesIn); offset != 56 {
		t.Fatalf("offsetof(BytesIn) = %d, want 56", offset)
	}
	if offset := unsafe.Offsetof(tcpInfoV0{}.SynRetrans); offset != 84 {
		t.Fatalf("offsetof(SynRetrans) = %d, want 84", offset)
	}
}
