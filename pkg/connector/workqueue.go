package connector

import (
	"context"
	"encoding/json"
	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"golang.org/x/sync/semaphore"
	"hash/fnv"
	"sync"
)

// Four fixed workers and 64 queued items per shard replace unbounded slices
// and goroutine-per-event dispatch. Saturation backpressures the one gateway
// reader; it never silently drops an event. Cancellation stops that generation.
type queuedDiscordEvent struct {
	historyEpoch, historyBefore string
	event                       any
	guild                       string
	generation                  uint64
	weight                      int64
}
type discordWorkQueue struct {
	ctx     context.Context
	cancel  context.CancelFunc
	queues  [4]chan queuedDiscordEvent
	mu      sync.Mutex
	pending map[string]bool
	budget  *semaphore.Weighted
}

func newDiscordWorkQueue(ctx context.Context, handle func(context.Context, queuedDiscordEvent)) *discordWorkQueue {
	ctx, cancel := context.WithCancel(ctx)
	q := &discordWorkQueue{ctx: ctx, cancel: cancel, pending: make(map[string]bool), budget: semaphore.NewWeighted(32 << 20)}
	for i := range q.queues {
		q.queues[i] = make(chan queuedDiscordEvent, 64)
		go func(queue <-chan queuedDiscordEvent) {
			for {
				select {
				case <-ctx.Done():
					return
				case work := <-queue:
					if ctx.Err() != nil {
						q.budget.Release(work.weight)
						return
					}
					if work.guild != "" {
						q.mu.Lock()
						delete(q.pending, work.guild)
						q.mu.Unlock()
					}
					handle(ctx, work)
					q.budget.Release(work.weight)
				}
			}
		}(q.queues[i])
	}
	return q
}
func (q *discordWorkQueue) submit(key string, work queuedDiscordEvent) bool {
	if work.guild != "" {
		q.mu.Lock()
		if q.pending[work.guild] {
			q.mu.Unlock()
			return true
		}
		q.pending[work.guild] = true
		q.mu.Unlock()
	}
	weight := int64(32 << 20)
	if raw, err := json.Marshal(work.event); err == nil {
		weight = min(max(int64(len(raw)), 1024), 32<<20)
	}
	work.weight = weight
	if err := q.budget.Acquire(q.ctx, weight); err != nil {
		if work.guild != "" {
			q.mu.Lock()
			delete(q.pending, work.guild)
			q.mu.Unlock()
		}
		return false
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(key))
	queue := q.queues[hash.Sum32()%uint32(len(q.queues))]
	select {
	case queue <- work:
		return true
	case <-q.ctx.Done():
		q.budget.Release(weight)
		if work.guild != "" {
			q.mu.Lock()
			delete(q.pending, work.guild)
			q.mu.Unlock()
		}
		return false
	}
}
func metadataEventKey(event any) string {
	switch e := event.(type) {
	case *discordgo.GuildCreate:
		return "guild:" + e.ID
	case *discordgo.GuildUpdate:
		return "guild:" + e.ID
	case *discordgo.GuildDelete:
		return "guild:" + e.ID
	case *discordgo.GuildRoleCreate:
		return "guild:" + e.GuildID
	case *discordgo.GuildRoleUpdate:
		return "guild:" + e.GuildID
	case *discordgo.GuildRoleDelete:
		return "guild:" + e.GuildID
	}
	return "account"
}
func (d *DiscordClient) queueDiscordWork(key string, event any) {
	d.workMu.Lock()
	if d.work == nil {
		d.work = newDiscordWorkQueue(d.UserLogin.Bridge.BackgroundCtx, func(ctx context.Context, work queuedDiscordEvent) {
			if ctx.Err() == nil && work.generation == d.workGeneration.Load() {
				d.handleDiscordEventContext(discordid.WithHistoryLive(ctx, work.historyEpoch, work.historyBefore), work.event)
			}
		})
	}
	q := d.work
	generation := d.workGeneration.Load()
	d.workMu.Unlock()
	guild := ""
	if e, ok := event.(*discordgo.GuildCreate); ok {
		guild = e.ID
	}
	epoch, before := "", ""
	if msg, ok := event.(*discordgo.MessageCreate); ok && msg.Message != nil {
		epoch, before = d.captureHistoryLive(msg.ChannelID, msg.ID)
	}
	q.submit(key, queuedDiscordEvent{event: event, guild: guild, generation: generation, historyEpoch: epoch, historyBefore: before})
}
func (d *DiscordClient) stopDiscordWork() {
	d.workMu.Lock()
	d.workGeneration.Add(1)
	if d.metadataWork != nil {
		d.metadataWork.cancel()
		d.metadataWork = nil
	}
	if d.work != nil {
		d.work.cancel()
		d.work = nil
	}
	d.workMu.Unlock()
}
