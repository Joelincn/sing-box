package connectretry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNormalizedDefaults(t *testing.T) {
	policy := Policy{Enabled: true}.Normalized()
	if policy.MaxAttempts != DefaultMaxAttempts {
		t.Fatalf("max attempts = %d", policy.MaxAttempts)
	}
	if policy.Budget != DefaultBudget {
		t.Fatalf("budget = %v", policy.Budget)
	}
	if len(policy.Delays) != len(DefaultDelays) {
		t.Fatalf("delays = %v", policy.Delays)
	}
}

func TestDelayFor(t *testing.T) {
	policy := Policy{Delays: []time.Duration{0, time.Second, 2 * time.Second}}.Normalized()
	cases := map[int]time.Duration{
		0: 0,
		1: 0,
		2: time.Second,
		3: 2 * time.Second,
		4: 2 * time.Second,
	}
	for attempt, expected := range cases {
		if actual := policy.DelayFor(attempt); actual != expected {
			t.Fatalf("delay for attempt %d = %v, expected %v", attempt, actual, expected)
		}
	}
}

func TestDoRetriesUntilSuccess(t *testing.T) {
	attempts := 0
	err := Do(context.Background(), Policy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      time.Second,
	}, nil, func(ctx context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("simulated reset")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, expected 3", attempts)
	}
}

func TestDoDisabledRunsOnce(t *testing.T) {
	attempts := 0
	err := Do(context.Background(), Policy{}, nil, func(ctx context.Context) error {
		attempts++
		return errors.New("simulated reset")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, expected 1", attempts)
	}
}

func TestDoStopsOnNonRetryableError(t *testing.T) {
	attempts := 0
	err := Do(context.Background(), Policy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      time.Second,
	}, nil, func(ctx context.Context) error {
		attempts++
		return errors.New("invalid address")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, expected 1", attempts)
	}
}

func TestDoBudgetBoundsWholeSequence(t *testing.T) {
	start := time.Now()
	err := Do(context.Background(), Policy{
		Enabled:     true,
		MaxAttempts: 4,
		Delays:      []time.Duration{0},
		Budget:      50 * time.Millisecond,
	}, nil, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error")
	}
	if elapsed > time.Second {
		t.Fatalf("sequence took %v, budget was 50ms", elapsed)
	}
}

func TestRetryable(t *testing.T) {
	if Retryable(context.Background(), nil) {
		t.Fatal("nil error must not be retryable")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if Retryable(cancelled, errors.New("boom")) {
		t.Fatal("cancelled context must not retry")
	}
	if Retryable(context.Background(), context.Canceled) {
		t.Fatal("context.Canceled must not retry")
	}
	if !Retryable(context.Background(), errors.New("dial tcp: i/o timeout")) {
		t.Fatal("dial timeout should be retryable")
	}
	if Retryable(context.Background(), errors.New("outbound not found")) {
		t.Fatal("configuration errors must not retry")
	}
}
