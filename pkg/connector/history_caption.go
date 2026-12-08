// Copyright (c) 2026
// SPDX-License-Identifier: AGPL-3.0-or-later

package connector

import (
	"errors"
	"strconv"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

// ConvertEdit can rename a merged text part to its attachment ID while retaining
// the original Matrix event. A later MergeCaption names it "" again. Resolve
// that one-part read representation to the existing mapping; never rename rows,
// generate a replacement event ID or merge ambiguous multipart mappings.
func resolveFetchedCaptionPart(room networkid.PortalKey, msg *bridgev2.BackfillMessage, known []*database.Message, baseID id.EventID, sender id.UserID) (*bridgev2.BackfillMessage, error) {
	hasBase := false
	for _, part := range msg.Parts {
		if part.ID == "" {
			hasBase = true
		}
	}
	if !hasBase {
		return msg, nil
	}
	var alias *database.Message
	for _, saved := range known {
		if saved.PartID != "" && saved.MXID == baseID {
			if alias != nil {
				return nil, errors.New("ambiguous edited caption mapping")
			}
			alias = saved
		}
	}
	if alias == nil {
		return msg, nil
	}
	if len(known) != 1 || len(msg.Parts) != 1 || msg.Parts[0].ID != "" || msg.Parts[0].DontBridge {
		return nil, errors.New("edited caption mapping is not a single merged part")
	}
	attachment, err := strconv.ParseInt(string(alias.PartID), 10, 64)
	thread := networkid.MessageID("")
	if msg.ThreadRoot != nil {
		thread = *msg.ThreadRoot
	}
	if err != nil || attachment <= 0 || strconv.FormatInt(attachment, 10) != string(alias.PartID) || alias.ID != msg.ID || alias.Room != room || alias.SenderID != msg.Sender.Sender || alias.SenderMXID != sender || alias.Timestamp.UnixMilli() != msg.Timestamp.UnixMilli() || alias.ThreadRoot != thread {
		return nil, errors.New("edited caption mapping identity mismatch")
	}
	result := *msg
	converted := *msg.ConvertedMessage
	part := *msg.Parts[0]
	part.ID = alias.PartID
	converted.Parts = []*bridgev2.ConvertedMessagePart{&part}
	result.ConvertedMessage = &converted
	return &result, nil
}

func (d *DiscordClient) resolveFetchedCaption(p *bridgev2.Portal, msg *bridgev2.BackfillMessage, known []*database.Message) (*bridgev2.BackfillMessage, error) {
	if len(known) == 0 {
		return msg, nil
	}
	base := d.UserLogin.Bridge.Matrix.GenerateDeterministicEventID(p.MXID, p.PortalKey, msg.ID, "")
	sender := d.UserLogin.Bridge.Matrix.GhostIntent(msg.Sender.Sender).GetMXID()
	if msg.Sender.IsFromMe && len(known) == 1 && known[0].IsDoublePuppeted {
		sender = d.UserLogin.UserMXID
	}
	return resolveFetchedCaptionPart(p.PortalKey, msg, known, base, sender)
}
