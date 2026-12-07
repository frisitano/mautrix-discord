package discordid

import "context"

type recoveryContextKey struct{}

// WithRecovery identifies bounded history hydration, never a user read action.
func WithRecovery(ctx context.Context) context.Context {
	return context.WithValue(ctx, recoveryContextKey{}, true)
}
func IsRecovery(ctx context.Context) bool { return ctx.Value(recoveryContextKey{}) == true }

type historyPageContextKey struct{}

// WithHistoryPage marks explicit one-page hydration, distinct from gap recovery.
func WithHistoryPage(ctx context.Context) context.Context {
	return context.WithValue(WithRecovery(ctx), historyPageContextKey{}, true)
}
func IsHistoryPage(ctx context.Context) bool { return ctx.Value(historyPageContextKey{}) == true }

type historyLiveContextKey struct{}
type historyLiveProof struct{ Epoch, Before string }

func WithHistoryLive(ctx context.Context, epoch, before string) context.Context {
	return context.WithValue(ctx, historyLiveContextKey{}, historyLiveProof{epoch, before})
}
func HistoryLive(ctx context.Context) (string, string) {
	p, _ := ctx.Value(historyLiveContextKey{}).(historyLiveProof)
	return p.Epoch, p.Before
}
