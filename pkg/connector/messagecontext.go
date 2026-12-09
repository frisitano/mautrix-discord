package connector

import (
	"context"
	"errors"
	"strconv"

	"go.mau.fi/mautrix-discord/pkg/discordid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

type messageContextKey struct{}

// GetMessageContext hydrates one native around page, never a latest or recovery
// window. It deliberately does not seed historyLive, update a recovery cursor,
// accept a message request, or acknowledge messages as read.
func (d *DiscordClient) GetMessageContext(ctx context.Context, p *bridgev2.Portal, native string) ([]id.EventID, id.EventID, string, []string, error) {
	n, err := strconv.ParseInt(native, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != native {
		return nil, "", "", nil, errors.New("invalid native context target")
	}
	if !d.IsLoggedIn() {
		return nil, "", "", nil, bridgev2.ErrNotLoggedIn
	}
	if p == nil || p.Receiver != d.UserLogin.ID || discordid.ParseChannelPortalID(p.ID) == "" {
		return nil, "", "", nil, errors.New("invalid context portal")
	}
	if err = d.requireMessageTarget(p, nil); err != nil {
		return nil, "", "", nil, err
	}
	var ids []id.EventID
	var target id.EventID
	var epoch string
	var proof []string
	_, err = d.queueHistoryJob(ctx, p, func(ctx context.Context, current *bridgev2.Portal) (bool, error) {
		ctx = context.WithValue(discordid.WithHistoryPage(ctx), messageContextKey{}, native)
		if err := d.refreshHistoryChannel(ctx, current); err != nil {
			return false, err
		}
		d.recoveryMu.Lock()
		epoch = d.historyEpochLocked()
		d.recoveryMu.Unlock()
		batch, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: current, Count: 50, Forward: false})
		if err != nil {
			return false, err
		}
		if batch == nil || len(batch.Messages) > 50 {
			return false, errors.New("message context unavailable")
		}
		proof, err = validateMessageContext(batch, native)
		if err != nil {
			return false, err
		}
		ids, _, err = d.persistHistoryPage(ctx, current, batch)
		if err != nil {
			return false, err
		}
		parts, err := d.UserLogin.Bridge.DB.Message.GetAllPartsByID(ctx, current.Receiver, networkid.MessageID(native))
		if err != nil {
			return false, err
		}
		for _, part := range parts {
			if part.Room == current.PortalKey && !part.HasFakeMXID() && part.MXID != "" {
				for _, eid := range ids {
					if part.MXID == eid {
						target = eid
						break
					}
				}
			}
			if target != "" {
				break
			}
		}
		if target == "" {
			return false, errors.New("target has no visible native message part")
		}
		d.recoveryMu.Lock()
		defer d.recoveryMu.Unlock()
		if epoch != d.historyEpochLocked() {
			return false, errors.New("context connection changed")
		}
		return false, nil
	})
	if err != nil {
		return nil, "", "", nil, err
	}
	return ids, target, epoch, proof, nil
}

func validateMessageContext(batch *bridgev2.FetchMessagesResponse, native string) ([]string, error) {
	if batch == nil || len(batch.Messages) > 50 {
		return nil, errors.New("message context unavailable")
	}
	var proof []string
	var previous int64
	found := false
	for _, msg := range batch.Messages {
		if msg == nil {
			return nil, errors.New("invalid native context message")
		}
		value := discordid.ParseMessageID(msg.ID)
		number, e := strconv.ParseInt(value, 10, 64)
		if e != nil || number <= previous || strconv.FormatInt(number, 10) != value {
			return nil, errors.New("invalid native context order")
		}
		previous = number
		proof = append(proof, value)
		found = found || value == native
	}
	if !found {
		return nil, errors.New("target is not present in native context")
	}
	return proof, nil
}
