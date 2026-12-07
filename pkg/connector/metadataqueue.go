package connector

import (
	"context"
	"sync"
	"time"
)

// Metadata work has its own single worker: an account's full discovery walk
// cannot occupy a message/control shard. Repeated changes coalesce to current
// state; excess distinct keys become one full reconciliation, never lost work.
type discordMetadataQueue struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	wake   chan struct{}
	dirty  map[string]bool
	full   bool
}

func newDiscordMetadataQueue(ctx context.Context, run func(context.Context, string)) *discordMetadataQueue {
	ctx, cancel := context.WithCancel(ctx)
	q := &discordMetadataQueue{cancel: cancel, wake: make(chan struct{}, 1), dirty: make(map[string]bool)}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
				q.mu.Lock()
				full := q.full
				q.full = false
				dirty := q.dirty
				q.dirty = make(map[string]bool)
				q.mu.Unlock()
				if full {
					run(ctx, "")
				} else {
					for key := range dirty {
						if ctx.Err() != nil {
							return
						}
						run(ctx, key)
					}
				}
			}
		}
	}()
	return q
}
func (q *discordMetadataQueue) add(key string) {
	q.mu.Lock()
	if key == "" || len(q.dirty) >= 256 {
		q.full = true
		q.dirty = make(map[string]bool)
	} else if !q.full {
		q.dirty[key] = true
	}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}
func (d *DiscordClient) scheduleMetadata(guild string) {
	d.workMu.Lock()
	if d.metadataWork == nil {
		generation := d.workGeneration.Load()
		d.metadataWork = newDiscordMetadataQueue(d.UserLogin.Bridge.BackgroundCtx, func(ctx context.Context, guild string) {
			if ctx.Err() != nil || generation != d.workGeneration.Load() {
				return
			}
			if guild == "" {
				d.runFullSync(ctx)
			} else {
				current, cancel := context.WithTimeout(ctx, 25*time.Second)
				err := d.syncGuild(current, guild)
				cancel()
				if err != nil {
					d.fullSyncDone.Store(false)
					d.UserLogin.Log.Error().Err(err).Msg("Discord guild discovery incomplete")
				}
			}
		})
	}
	q := d.metadataWork
	d.workMu.Unlock()
	q.add(guild)
}
