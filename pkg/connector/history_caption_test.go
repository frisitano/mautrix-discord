// Copyright (c) 2026
// SPDX-License-Identifier: AGPL-3.0-or-later

package connector

import (
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"testing"
	"time"
)

func TestFetchedCaptionReusesKnownPartWithoutMappingMutation(t *testing.T) {
	room := networkid.PortalKey{ID: "channel", Receiver: "account"}
	msg := &bridgev2.BackfillMessage{ID: "message", Timestamp: time.UnixMilli(1234), Sender: bridgev2.EventSender{Sender: "peer"}, ConvertedMessage: &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "synthetic caption"}}}}}
	saved := &database.Message{ID: msg.ID, PartID: "123", MXID: "$base", Room: room, SenderID: "peer", SenderMXID: "@peer:test", Timestamp: msg.Timestamp}
	resolved, err := resolveFetchedCaptionPart(room, msg, []*database.Message{saved}, "$base", "@peer:test")
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Parts[0].ID != "123" || msg.Parts[0].ID != "" || saved.PartID != "123" || saved.MXID != "$base" {
		t.Fatal("did not preserve original mapping and conversion")
	}
	missing, err := missingRecoveryMessage(room, resolved, []*database.Message{saved})
	if err != nil || len(missing.Parts) != 0 {
		t.Fatal("resolved part would be inserted again", err)
	}
	for _, field := range []string{"native", "room", "account", "sender", "matrixsender", "timestamp", "thread", "nonnumeric", "multiple"} {
		t.Run(field, func(t *testing.T) {
			other := *saved
			known := []*database.Message{&other}
			switch field {
			case "native":
				other.ID = "foreign"
			case "room":
				other.Room.ID = "foreign"
			case "account":
				other.Room.Receiver = "foreign"
			case "sender":
				other.SenderID = "foreign"
			case "matrixsender":
				other.SenderMXID = "@foreign:test"
			case "timestamp":
				other.Timestamp = other.Timestamp.Add(time.Second)
			case "thread":
				other.ThreadRoot = "legacy"
			case "nonnumeric":
				other.PartID = "arbitrary"
			case "multiple":
				known = append(known, &other)
			}
			if _, err := resolveFetchedCaptionPart(room, msg, known, "$base", "@peer:test"); err == nil {
				t.Fatal("unsafe alias accepted")
			}
		})
	}
}

func TestFetchedCaptionLeavesAlreadyNamedAndUnsupportedPartsAlone(t *testing.T) {
	room := networkid.PortalKey{ID: "channel", Receiver: "account"}
	known := []*database.Message{{ID: "message", PartID: "123", MXID: "$base", Room: room}}
	for _, parts := range [][]*bridgev2.ConvertedMessagePart{nil, {{ID: "123"}}} {
		msg := &bridgev2.BackfillMessage{ID: "message", ConvertedMessage: &bridgev2.ConvertedMessage{Parts: parts}}
		got, err := resolveFetchedCaptionPart(room, msg, known, "$base", "@peer:test")
		if err != nil || got != msg {
			t.Fatal("already named or unsupported part was altered", err)
		}
	}
}
