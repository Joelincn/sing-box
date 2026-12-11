package adapter

import (
	"context"
	"sync/atomic"
)

// ConnectAttemptToken identifies one logical connection attempt. Every
// transparent retry of the same dial shares the token, so outbound groups can
// account at most one failure per connection instead of once per retry.
type ConnectAttemptToken uint64

var connectAttemptTokenCounter atomic.Uint64

// NewConnectAttemptToken allocates a process-wide unique token. Tokens from
// this allocator are comparable across all retry sources (connections and URL
// tests), so downstream accounting never mistakes one for another.
func NewConnectAttemptToken() ConnectAttemptToken {
	return ConnectAttemptToken(connectAttemptTokenCounter.Add(1))
}

type connectAttemptTokenKey struct{}

// WithConnectAttemptToken attaches a per-connection token to ctx.
func WithConnectAttemptToken(ctx context.Context, token ConnectAttemptToken) context.Context {
	return context.WithValue(ctx, connectAttemptTokenKey{}, token)
}

// ConnectAttemptTokenFromContext reports the per-connection token, if any.
func ConnectAttemptTokenFromContext(ctx context.Context) (ConnectAttemptToken, bool) {
	if ctx == nil {
		return 0, false
	}
	token, loaded := ctx.Value(connectAttemptTokenKey{}).(ConnectAttemptToken)
	return token, loaded
}
