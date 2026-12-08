package connector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"maps"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"strings"
	"sync"
	"time"
)

func (d *DiscordClient) latestRecoveryID(ctx context.Context, p *bridgev2.Portal) (string, error) {
	var value string
	err := d.UserLogin.Bridge.DB.QueryRow(ctx, `SELECT id FROM message WHERE bridge_id=$1 AND room_id=$2 AND room_receiver=$3 AND mxid NOT LIKE '~fake:%' ORDER BY length(id) DESC,id DESC LIMIT 1`, p.Bridge.ID, p.ID, p.Receiver).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "0", nil
	}
	return value, err
}
func (d *DiscordClient) snapshotRecovery(ctx context.Context) error {
	// Synthetic state-only fixtures have no owning bridge database.
	if d.connector == nil || d.connector.DB == nil || d.UserLogin == nil || d.UserLogin.Bridge == nil || d.UserLogin.Bridge.DB == nil {
		return nil
	}
	d.recoveryMu.Lock()
	defer d.recoveryMu.Unlock()
	d.recoveryGeneration++
	ups, err := d.connector.Bridge.DB.UserPortal.GetAllForLogin(ctx, d.UserLogin.UserLogin)
	if err != nil {
		return err
	}
	return d.connector.DB.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, up := range ups {
			p, err := d.connector.Bridge.GetExistingPortalByKey(ctx, up.Portal)
			if err != nil {
				return err
			}
			if p == nil || p.MXID == "" || discordid.ParseChannelPortalID(p.ID) == "" {
				continue
			}
			anchor, err := d.latestRecoveryID(ctx, p)
			if err != nil {
				return err
			}
			if _, err = d.connector.DB.Exec(ctx, `INSERT INTO discord_recovery(user_login_id,channel_id,anchor) VALUES($1,$2,$3) ON CONFLICT(user_login_id,channel_id) DO UPDATE SET anchor=CASE WHEN discord_recovery.dirty THEN discord_recovery.anchor ELSE excluded.anchor END,dirty=true`, d.UserLogin.ID, p.ID, anchor); err != nil {
				return err
			}
		}
		return nil
	})
}

// RefreshConversation hydrates one owned room, independently of viewing/read
// policy. The normal portal event loop serializes injection with live traffic.
// A true result means a durable continuation remains, not that it is caught up.
func (d *DiscordClient) RefreshConversation(ctx context.Context, p *bridgev2.Portal) (bool, error) {
	if d.recoveryBlocked.Load() {
		return false, errors.New("Discord recovery boundary unavailable; reconnect after resolving database errors")
	}
	if p.Receiver != d.UserLogin.ID || discordid.ParseChannelPortalID(p.ID) == "" {
		return false, errors.New("invalid Discord recovery portal")
	}
	return d.queueHistoryJob(ctx, p, d.refreshConversation)
}

type historyWaiter struct {
	ctx     context.Context
	ready   chan struct{}
	granted bool
}

func (d *DiscordClient) releaseHistorySlot() {
	d.historyJobMu.Lock()
	defer d.historyJobMu.Unlock()
	next := d.historyJobWaiter
	d.historyJobWaiter = nil
	if next != nil && next.ctx.Err() == nil {
		next.granted = true
		close(next.ready)
	} else {
		d.historyJobBusy = false
	}
}

func (d *DiscordClient) acquireHistorySlot(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	release := sync.OnceFunc(d.releaseHistorySlot)
	d.historyJobMu.Lock()
	if !d.historyJobBusy {
		d.historyJobBusy = true
		d.historyJobMu.Unlock()
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		return release, nil
	}
	// A cancelled waiter may be replaced synchronously, before its goroutine
	// runs cleanup. Identity checks keep that cleanup from removing its successor.
	if old := d.historyJobWaiter; old != nil && old.ctx.Err() == nil {
		d.historyJobMu.Unlock()
		return nil, errors.New("Discord history requests are busy; retry explicitly")
	}
	waiter := &historyWaiter{ctx: ctx, ready: make(chan struct{})}
	d.historyJobWaiter = waiter
	d.historyJobMu.Unlock()
	select {
	case <-waiter.ready:
	case <-ctx.Done():
	}
	d.historyJobMu.Lock()
	granted := waiter.granted
	if d.historyJobWaiter == waiter {
		d.historyJobWaiter = nil
	}
	d.historyJobMu.Unlock()
	if err := ctx.Err(); err != nil {
		if granted {
			release()
		}
		return nil, err
	}
	return release, nil
}

func (d *DiscordClient) queueHistoryJob(ctx context.Context, p *bridgev2.Portal, handle func(context.Context, *bridgev2.Portal) (bool, error)) (bool, error) {
	// SDK enqueue is not context-aware. Keep one outstanding SDK job and at
	// most one context-cancellable waiting request per account. A stable new
	// channel can wait for the cancelled prior channel instead of failing at once.
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	release, err := d.acquireHistorySlot(ctx)
	if err != nil {
		return false, err
	}
	type outcome struct {
		more bool
		err  error
	}
	done := make(chan outcome, 1)
	finished := make(chan struct{})
	evt := &simplevent.EventMeta{PortalKey: p.PortalKey, Type: bridgev2.RemoteEventUnknown, PreHandleWithResultFunc: func(_ context.Context, current *bridgev2.Portal) *bridgev2.EventHandlingResult {
		more, err := handle(ctx, current)
		release()
		done <- outcome{more, err}
		close(finished)
		res := bridgev2.EventHandlingResultSuccess.WithError(err)
		return &res
	}}
	queuedResult := make(chan bridgev2.EventHandlingResult, 1)
	go func() {
		defer release()
		if ctx.Err() != nil {
			queuedResult <- bridgev2.EventHandlingResultSuccess.WithError(ctx.Err())
			return
		}
		queued := d.UserLogin.QueueRemoteEvent(evt)
		queuedResult <- queued
		if queued.Success && !queued.Ignored {
			select {
			case <-finished:
			case <-d.UserLogin.Bridge.BackgroundCtx.Done():
			}
		}
	}()
	select {
	case queued := <-queuedResult:
		if !queued.Success || queued.Ignored {
			return false, fmt.Errorf("cannot queue Discord recovery: %v", queued.Error)
		}
	case <-ctx.Done():
		return false, ctx.Err()
	}

	select {
	case result := <-done:
		return result.more, result.err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (d *DiscordClient) refreshConversation(ctx context.Context, p *bridgev2.Portal) (bool, error) {
	d.recoveryMu.Lock()
	generation := d.recoveryGeneration
	d.recoveryMu.Unlock()
	if err := ctx.Err(); err != nil {
		return true, err
	}
	ctx = discordid.WithRecovery(ctx)
	channel := discordid.ParseChannelPortalID(p.ID)
	if err := d.requireNativeChannel(ctx, channel, false); err != nil {
		return false, err
	}
	var anchor string
	var dirty bool
	var revision int64
	err := d.connector.DB.QueryRow(ctx, `SELECT anchor,dirty,revision FROM discord_recovery WHERE user_login_id=$1 AND channel_id=$2`, d.UserLogin.ID, p.ID).Scan(&anchor, &dirty, &revision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if errors.Is(err, sql.ErrNoRows) {
		// A newly materialized room gets a latest window; existing empty rooms had
		// sentinel0 captured before any post-reconnect live event could arrive.
		if _, e := d.connector.DB.Exec(ctx, `INSERT INTO discord_recovery(user_login_id,channel_id,anchor) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, d.UserLogin.ID, p.ID, anchor); e != nil {
			return false, e
		}
		dirty = true
	}
	if !dirty {
		return false, nil
	}
	initial := anchor == "" || anchor == "0"
	for page := 0; page < 4; page++ {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		var boundary *database.Message
		if !initial {
			boundary = &database.Message{ID: discordid.MakeMessageID(anchor), Room: p.PortalKey}
		}
		batch, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: p, Forward: true, AnchorMessage: boundary, Count: 50})
		if err != nil {
			return true, err
		}
		if batch == nil {
			return true, errors.New("Discord recovery returned no result")
		}
		var fresh []*bridgev2.BackfillMessage
		next := anchor
		for index, msg := range batch.Messages {
			id := discordid.ParseMessageID(msg.ID)
			if compareMessageIDs(id, next) > 0 {
				next = id
			}
			known, e := d.UserLogin.Bridge.DB.Message.GetAllPartsByID(ctx, p.Receiver, msg.ID)
			if e != nil {
				return true, e
			}
			msg, e = d.resolveFetchedCaption(p, msg, known)
			if e != nil {
				return true, e
			}
			batch.Messages[index] = msg
			clone, e := missingRecoveryMessage(p.PortalKey, msg, known)
			if e != nil {
				return true, e
			}
			if len(msg.Parts) == 0 {
				if len(known) == 0 {
					placeholder := &database.Message{ID: msg.ID, Room: p.PortalKey, Timestamp: msg.Timestamp, SenderID: msg.Sender.Sender}
					placeholder.SetFakeMXID()
					if e = d.UserLogin.Bridge.DB.Message.Insert(ctx, placeholder); e != nil {
						return true, e
					}
				}
				continue
			}
			if len(clone.Parts) == 0 {
				continue
			}
			fresh = append(fresh, clone)
		}
		// SendBatch bypasses the SDK's age-based force-mark-read wrapper. Hydration
		// never issues local/public/native read acknowledgements.
		if len(fresh) > 0 {
			if err = p.Internal().SendBatch(discordid.WithRecovery(ctx), d.UserLogin, fresh, true, false, false); err != nil {
				return true, err
			}
		}
		if err = d.verifyRecoveredParts(ctx, p, batch.Messages); err != nil {
			return true, err
		}

		if initial || !batch.HasMore {
			err = d.commitRecovery(generation, func() error {
				return d.saveRecoveryCursor(ctx, p, anchor, next, revision, true)
			})
			if errors.Is(err, errRecoveryBusy) {
				return true, nil
			}
			return false, err
		}
		if compareMessageIDs(next, anchor) <= 0 {
			return true, errors.New("Discord recovery did not advance")
		}
		if err = d.commitRecovery(generation, func() error {
			return d.saveRecoveryCursor(ctx, p, anchor, next, revision, false)
		}); err != nil {
			return true, err
		}
		anchor = next
	}
	return true, nil
}

func (d *DiscordClient) commitRecovery(generation uint64, commit func() error) error {
	d.recoveryMu.Lock()
	defer d.recoveryMu.Unlock()
	if d.recoveryGeneration != generation {
		return errors.New("Discord reconnected during recovery; cursor retained")
	}
	return commit()
}

func (d *DiscordClient) verifyRecoveredParts(ctx context.Context, p *bridgev2.Portal, messages []*bridgev2.BackfillMessage) error {
	for _, msg := range messages {
		for _, part := range msg.Parts {
			saved, err := d.UserLogin.Bridge.DB.Message.GetPartByID(ctx, p.Receiver, msg.ID, part.ID)
			if err != nil {
				return err
			}
			if saved == nil || saved.Room != p.PortalKey || !part.DontBridge && (saved.MXID == "" || strings.HasPrefix(string(saved.MXID), "~fake:")) {
				return errors.New("Discord recovery part mapping was not persisted")
			}
		}
	}
	return nil
}

// Keep the original conversion immutable: retry only missing native parts, with
// their original index rather than their new position in a filtered slice.
func missingRecoveryMessage(room networkid.PortalKey, msg *bridgev2.BackfillMessage, known []*database.Message) (*bridgev2.BackfillMessage, error) {
	partsByID := make(map[networkid.PartID]*database.Message, len(known))
	for _, part := range known {
		if part.Room != room {
			return nil, errors.New("Discord recovery identity mismatch")
		}
		partsByID[part.PartID] = part
	}
	clone := *msg
	converted := *msg.ConvertedMessage
	clone.ConvertedMessage = &converted
	converted.Parts = nil
	for index, part := range msg.Parts {
		if saved := partsByID[part.ID]; saved != nil {
			if !part.DontBridge && (saved.MXID == "" || strings.HasPrefix(string(saved.MXID), "~fake:")) {
				return nil, errors.New("Discord recovery has an incomplete existing part")
			}
			continue
		}
		cp := *part
		cp.Extra = maps.Clone(part.Extra)
		if cp.Extra == nil {
			cp.Extra = make(map[string]any)
		}
		cp.Extra["fi.mau.discord.part_index"] = index
		converted.Parts = append(converted.Parts, &cp)
	}
	return &clone, nil
}

var errRecoveryBusy = errors.New("Discord recovery retained newer live admissions")

func (d *DiscordClient) saveRecoveryCursor(ctx context.Context, p *bridgev2.Portal, anchor, next string, revision int64, complete bool) error {
	// A verified prefix can advance even if newer live events arrived. Only an
	// unchanged admission revision may declare the channel clean.
	var dirty bool
	err := d.connector.DB.QueryRow(ctx, `UPDATE discord_recovery SET anchor=$4,dirty=NOT($5 AND revision=$6) WHERE user_login_id=$1 AND channel_id=$2 AND anchor=$3 AND revision>=$6 RETURNING dirty`, d.UserLogin.ID, p.ID, anchor, next, complete, revision).Scan(&dirty)
	if err != nil {
		return err
	}
	if complete && dirty {
		return errRecoveryBusy
	}
	return nil
}

// Capture the last durable boundary BEFORE dispatch, not after a failed handler.
// Each admission invalidates an in-flight completion, even when already dirty.
func (d *DiscordClient) markRecoveryDirty(ctx context.Context, p *bridgev2.Portal) error {
	d.recoveryMu.Lock()
	defer d.recoveryMu.Unlock()
	var dirty bool
	err := d.connector.DB.QueryRow(ctx, `SELECT dirty FROM discord_recovery WHERE user_login_id=$1 AND channel_id=$2`, d.UserLogin.ID, p.ID).Scan(&dirty)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	anchor := ""
	if err == nil && !dirty {
		anchor, err = d.latestRecoveryID(ctx, p)
		if err != nil {
			return err
		}
	}
	_, err = d.connector.DB.Exec(ctx, `INSERT INTO discord_recovery(user_login_id,channel_id,anchor,revision) VALUES($1,$2,$3,1) ON CONFLICT(user_login_id,channel_id) DO UPDATE SET anchor=CASE WHEN discord_recovery.dirty THEN discord_recovery.anchor ELSE excluded.anchor END,dirty=true,revision=discord_recovery.revision+1`, d.UserLogin.ID, p.ID, anchor)
	return err
}
