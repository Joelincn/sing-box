package outboundquality

import (
	"testing"
	"time"
)

func TestManagerRecordAndStats(t *testing.T) {
	manager := NewManager()
	// 10s transfer, 10 MB => 8 Mbps payload goodput.
	recordMbps := func(tag string, mbps float64, count int) {
		for i := 0; i < count; i++ {
			bytes := uint64(mbps * 1e6 * 10 / 8)
			manager.Record(tag, bytes, 10*time.Second)
		}
	}
	recordMbps("node-a", 10, 3)
	recordMbps("node-b", 20, 1)
	recordMbps("node-b", 40, 2)
	// Tiny samples are discarded by Record.
	manager.Record("node-b", 1024, time.Second)

	median, count := manager.Stats("node-a", time.Now(), 10*time.Minute, 512*1024, 2*time.Second)
	if count != 3 {
		t.Fatalf("node-a samples = %d, want 3", count)
	}
	if median < 9.9 || median > 10.1 {
		t.Fatalf("node-a median = %v Mbps, want 10", median)
	}

	median, count = manager.Stats("node-b", time.Now(), 10*time.Minute, 512*1024, 2*time.Second)
	if count != 3 || median < 39.9 || median > 40.1 {
		t.Fatalf("node-b median = %v Mbps count=%d, want 40/3", median, count)
	}

	// Stricter threshold drops samples that were accepted by Record.
	_, count = manager.Stats("node-b", time.Now(), 10*time.Minute, 100*1024*1024, 2*time.Second)
	if count != 0 {
		t.Fatalf("strict byte threshold samples = %d, want 0", count)
	}

	// Samples outside window are ignored.
	_, count = manager.Stats("node-a", time.Now().Add(time.Hour), 10*time.Minute, 512*1024, 2*time.Second)
	if count != 0 {
		t.Fatalf("expired window samples = %d, want 0", count)
	}
}

func TestManagerListeners(t *testing.T) {
	manager := NewManager()
	var got []string
	id := manager.AddListener(func(tag string) {
		got = append(got, tag)
	})
	manager.Record("x", 1024*1024, 2*time.Second)
	manager.Record("x", 1024*1024, 2*time.Second)
	if len(got) != 2 {
		t.Fatalf("listener calls = %d, want 2", len(got))
	}
	manager.RemoveListener(id)
	manager.Record("x", 1024*1024, 2*time.Second)
	if len(got) != 2 {
		t.Fatalf("listener called after remove")
	}
}

func TestManagerRingKeepsPreferredSamples(t *testing.T) {
	manager := NewManager()
	// A large qualifying sample followed by many sub-threshold samples must
	// stay in the ring for default group thresholds.
	manager.Record("node", 2*1024*1024, 2*time.Second)
	for i := 0; i < maxSamplesPerTag+16; i++ {
		manager.Record("node", 128*1024, time.Second)
	}
	median, count := manager.Stats("node", time.Now(), time.Minute, 512*1024, 2*time.Second)
	if count != 1 || median <= 0 {
		t.Fatalf("preferred sample count=%d median=%v, want preserved sample", count, median)
	}
}
