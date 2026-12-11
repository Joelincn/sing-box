package adapter

import "context"

// ConnectAttemptToken identifies one logical connection attempt. Every
// transparent retry of the same dial shares the token, so outbound groups can
// account at most one failure per connection instead of once per retry.
type ConnectAttemptToken uint64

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
