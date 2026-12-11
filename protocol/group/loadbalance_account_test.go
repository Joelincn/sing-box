package group

import (
	"context"
	"testing"

	"github.com/sagernet/sing-box/adapter"
)

func TestAccountFailureDeduplicatesPerConnection(t *testing.T) {
	group := &LoadBalanceGroup{
		failureTokenMax: make(map[string]adapter.ConnectAttemptToken),
	}
	ctx := adapter.WithConnectAttemptToken(context.Background(), 1)

	count, notify := group.accountFailure(ctx, "a")
	if !count || !notify {
		t.Fatalf("first failure should count and notify, got count=%v notify=%v", count, notify)
	}

	count, notify = group.accountFailure(ctx, "a")
	if count || notify {
		t.Fatalf("retry on the same node must not count or notify again, got count=%v notify=%v", count, notify)
	}

	// A retry may land on another member: that member is counted once, but the
	// forced URL test stays deduped for the connection.
	count, notify = group.accountFailure(ctx, "b")
	if !count {
		t.Fatal("failure on a different node should be counted once")
	}
	if notify {
		t.Fatal("forced URL test should be deduped per connection")
	}

	next := adapter.WithConnectAttemptToken(context.Background(), 2)
	count, notify = group.accountFailure(next, "a")
	if !count || !notify {
		t.Fatalf("a new connection must count and notify again, got count=%v notify=%v", count, notify)
	}
}

func TestAccountFailureWithoutTokenAlwaysCounts(t *testing.T) {
	group := &LoadBalanceGroup{
		failureTokenMax: make(map[string]adapter.ConnectAttemptToken),
	}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		count, notify := group.accountFailure(ctx, "a")
		if !count || !notify {
			t.Fatalf("attempt %d without a token should count and notify", i+1)
		}
	}
}

// Concurrent connections to the same node may interleave their retries. A
// single-slot cache would recount the older connection's retry after the newer
// connection overwrote the slot; the monotonic token high-water mark keeps it
// counted exactly once.
func TestAccountFailureDeduplicatesAcrossConcurrentConnections(t *testing.T) {
	group := &LoadBalanceGroup{
		failureTokenMax: make(map[string]adapter.ConnectAttemptToken),
	}
	older := adapter.WithConnectAttemptToken(context.Background(), 1)
	newer := adapter.WithConnectAttemptToken(context.Background(), 2)

	if count, _ := group.accountFailure(older, "a"); !count {
		t.Fatal("first failure should be counted")
	}
	if count, _ := group.accountFailure(newer, "a"); !count {
		t.Fatal("failure of a newer connection should be counted")
	}
	if count, notify := group.accountFailure(older, "a"); count || notify {
		t.Fatalf("retry of an already counted connection must be ignored, got count=%v notify=%v", count, notify)
	}
}
