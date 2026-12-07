package discordid

import "context"

type recoveryContextKey struct{}

// WithRecovery identifies bounded history hydration, never a user read action.
func WithRecovery(ctx context.Context) context.Context {
	return context.WithValue(ctx, recoveryContextKey{}, true)
}
func IsRecovery(ctx context.Context) bool { return ctx.Value(recoveryContextKey{}) == true }
