// Package connectretry implements the transparent TCP dial retry policy used
// by user connections and by URL test probes.
package connectretry

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/sagernet/sing/common/logger"
)

const (
	DefaultMaxAttempts = 4
	DefaultBudget      = 10 * time.Second
)

var DefaultDelays = []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}

// Policy configures transparent retries of a failed TCP dial.
type Policy struct {
	Enabled     bool
	MaxAttempts int
	Delays      []time.Duration
	Budget      time.Duration
}

func (p Policy) Normalized() Policy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if len(p.Delays) == 0 {
		p.Delays = DefaultDelays
	}
	if p.Budget <= 0 {
		p.Budget = DefaultBudget
	}
	return p
}

func (p Policy) DelayFor(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}
	index := attempt - 1
	if index >= len(p.Delays) {
		index = len(p.Delays) - 1
	}
	return p.Delays[index]
}

// Retryable reports whether a dial error is worth another attempt. The caller
// giving up, context cancellation and configuration errors are not retryable;
// per-attempt dial timeouts are.
func Retryable(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx.Err() != nil {
		// The caller (application or probe budget) gave up.
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	message := err.Error()
	for _, fatal := range []string{
		"outbound not found",
		"not resolved",
		"invalid address",
		"unsupported",
		"no available outbound",
		"missing fakeip record",
	} {
		if strings.Contains(message, fatal) {
			return false
		}
	}
	return true
}

// Do runs attempt until it succeeds, the policy is exhausted, or a
// non-retryable error occurs. When enabled, the whole sequence including
// delays is bounded by policy.Budget. A non-nil logger records each retry at
// debug level, so probes can be diagnosed like user connections.
func Do(ctx context.Context, policy Policy, log logger.Logger, attempt func(ctx context.Context) error) error {
	policy = policy.Normalized()
	if !policy.Enabled {
		return attempt(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, policy.Budget)
	defer cancel()
	start := time.Now()
	var err error
	for attemptIndex := 0; attemptIndex < policy.MaxAttempts; attemptIndex++ {
		if attemptIndex > 0 {
			delay := policy.DelayFor(attemptIndex)
			if time.Since(start)+delay >= policy.Budget {
				return err
			}
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return err
				case <-timer.C:
				}
			}
		}
		err = attempt(ctx)
		if err == nil {
			if attemptIndex > 0 && log != nil {
				log.Debug("connect retry succeeded on attempt ", attemptIndex+1)
			}
			return nil
		}
		if !Retryable(ctx, err) {
			if log != nil {
				log.Debug("connect retry stopped after attempt ", attemptIndex+1, ": ", err)
			}
			return err
		}
		if log != nil && attemptIndex+1 < policy.MaxAttempts {
			log.Debug("connect retry attempt ", attemptIndex+2, "/", policy.MaxAttempts, ": ", err)
		}
	}
	if log != nil && policy.MaxAttempts > 1 {
		log.Debug("connect retry failed after ", policy.MaxAttempts, " attempts: ", err)
	}
	return err
}
