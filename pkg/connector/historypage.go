package connector

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/id"
	"strconv"
	"strings"
)

// ConversationHistoryPage fetches exactly one native page relative to an owned
// original message. An empty anchor means the latest window, not after=0.
// Returned event IDs are the verified page, never a scan of the global cache.
func (d *DiscordClient) ConversationHistoryPage(ctx context.Context, p *bridgev2.Portal, before *database.Message) ([]id.EventID, id.EventID, string, []string, bool, error) {
	if !d.IsLoggedIn() {
		return nil, "", "", nil, false, bridgev2.ErrNotLoggedIn
	}
	if p.Receiver != d.UserLogin.ID || discordid.ParseChannelPortalID(p.ID) == "" {
		return nil, "", "", nil, false, errors.New("invalid history portal")
	}
	if err := d.requireMessageTarget(p, before); err != nil {
		return nil, "", "", nil, false, err
	}
	var ids []id.EventID
	var cursor id.EventID
	var epoch string
	var proof []string
	more, err := d.queueHistoryJob(ctx, p, func(ctx context.Context, current *bridgev2.Portal) (bool, error) {
		ctx = discordid.WithHistoryPage(ctx)
		if err := d.refreshHistoryChannel(ctx, current); err != nil {
			return false, err
		}
		var previous historyLiveBoundary
		d.recoveryMu.Lock()
		epoch = d.historyEpochLocked()
		previous = d.historyLive[string(p.ID)]
		d.recoveryMu.Unlock()
		batch, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: current, AnchorMessage: before, Forward: false, Count: 50})
		if err != nil {
			return false, err
		}
		if batch == nil {
			return false, errors.New("history page unavailable")
		}
		if len(batch.Messages) > 50 {
			return false, errors.New("history page exceeds message limit")
		}
		last := ""
		for _, msg := range batch.Messages {
			native := discordid.ParseMessageID(msg.ID)
			n, parseErr := strconv.ParseInt(native, 10, 64)
			if parseErr != nil || n <= 0 || strconv.FormatInt(n, 10) != native || last != "" && compareMessageIDs(native, last) <= 0 || before != nil && compareMessageIDs(native, discordid.ParseMessageID(before.ID)) >= 0 {
				return false, errors.New("history is not an adjacent before page")
			}
			last = native
			proof = append(proof, native)
		}
		ids, cursor, err = d.persistHistoryPage(ctx, p, batch)
		if err != nil {
			return false, err
		}
		d.recoveryMu.Lock()
		defer d.recoveryMu.Unlock()
		if epoch != d.historyEpochLocked() {
			return false, errors.New("history connection changed")
		}
		if before == nil && d.historyLive[string(p.ID)] == previous {
			if d.historyLive == nil {
				d.historyLive = map[string]historyLiveBoundary{}
			}
			d.historyLive[string(p.ID)] = historyLiveBoundary{epoch, last}
		}
		return batch.HasMore, nil
	})
	if err != nil {
		return nil, "", "", nil, false, err
	}
	if more && cursor == "" {
		return nil, "", "", nil, false, errors.New("history cursor unavailable")
	}
	return ids, cursor, epoch, proof, more, nil
}

type historyLiveBoundary struct{ epoch, id string }

func (d *DiscordClient) historyEpochLocked() string {
	if d.historyInstance == "" {
		d.historyInstance = rand.Text()
	}
	return fmt.Sprintf("%s/%d", d.historyInstance, d.recoveryGeneration)
}
func (d *DiscordClient) captureHistoryLive(channel, message string) (string, string) {
	d.recoveryMu.Lock()
	defer d.recoveryMu.Unlock()
	epoch := d.historyEpochLocked()
	if d.historyLive == nil {
		d.historyLive = map[string]historyLiveBoundary{}
	}
	previous := d.historyLive[channel]
	before := ""
	if previous.epoch == epoch {
		before = previous.id
	}
	if len(d.historyLive) >= 4096 {
		clear(d.historyLive)
		before = ""
	}
	d.historyLive[channel] = historyLiveBoundary{epoch, message}
	return epoch, before
}

// persistHistoryPage retains exact converted part identities and verifies every
// durable mapping before exposing page IDs. It never advances a recovery cursor
// or supplies a read marker; callers own separate page/context continuity.
func (d *DiscordClient) persistHistoryPage(ctx context.Context, p *bridgev2.Portal, batch *bridgev2.FetchMessagesResponse) ([]id.EventID, id.EventID, error) {
	var ids []id.EventID
	var cursor id.EventID
	var err error
	var fresh []*bridgev2.BackfillMessage
	parts := 0
	for index, msg := range batch.Messages {
		parts += len(msg.Parts)
		if parts > 512 {
			return nil, "", errors.New("history page exceeds part limit")
		}
		known, err := d.UserLogin.Bridge.DB.Message.GetAllPartsByID(ctx, p.Receiver, msg.ID)
		if err != nil {
			return nil, "", err
		}
		msg, err = d.resolveFetchedCaption(p, msg, known)
		if err != nil {
			return nil, "", err
		}
		batch.Messages[index] = msg
		clone, err := missingRecoveryMessage(p.PortalKey, msg, known)
		if err != nil {
			return nil, "", err
		}
		if len(msg.Parts) == 0 && len(known) == 0 {
			placeholder := &database.Message{ID: msg.ID, Room: p.PortalKey, Timestamp: msg.Timestamp, SenderID: msg.Sender.Sender}
			placeholder.SetFakeMXID()
			if err = d.UserLogin.Bridge.DB.Message.Insert(ctx, placeholder); err != nil {
				return nil, "", err
			}
		}
		if len(clone.Parts) > 0 {
			fresh = append(fresh, clone)
		}
	}
	if len(fresh) > 0 {
		if err = p.Internal().SendBatch(ctx, d.UserLogin, fresh, true, false, false); err != nil {
			return nil, "", err
		}
	}
	if err = d.verifyRecoveredParts(ctx, p, batch.Messages); err != nil {
		return nil, "", err
	}
	for i, msg := range batch.Messages {
		saved, err := d.UserLogin.Bridge.DB.Message.GetAllPartsByID(ctx, p.Receiver, msg.ID)
		if err != nil {
			return nil, "", err
		}
		if len(saved) == 0 {
			return nil, "", errors.New("history cursor not persisted")
		}
		if i == 0 {
			cursor = saved[0].MXID
		}
		for _, expected := range msg.Parts {
			if expected.DontBridge {
				continue
			}
			part, err := d.UserLogin.Bridge.DB.Message.GetPartByID(ctx, p.Receiver, msg.ID, expected.ID)
			if err != nil {
				return nil, "", err
			}
			if part == nil || part.Room != p.PortalKey || part.MXID == "" || strings.HasPrefix(string(part.MXID), "~fake:") {
				return nil, "", errors.New("history part unavailable")
			}
			ids = append(ids, part.MXID)
		}
	}

	return ids, cursor, nil
}
