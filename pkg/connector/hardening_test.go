package connector

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordid"
)

func testAttachment(i int) discordid.MediaInfo {
	return discordid.NewMediaInfoV1("1", "2", "3", fmt.Sprint(i+1))
}
func testAttachmentURL(extra string) string {
	return fmt.Sprintf("https://cdn.discordapp.com/attachments/2/3/file?ex=%08x&x=%s", time.Now().Add(time.Hour).Unix(), extra)
}

func TestAttachmentCacheBoundAndRecentUse(t *testing.T) {
	const limit = 1024
	cache := NewAttachmentCache()
	for i := 0; i < limit; i++ {
		info := testAttachment(i)
		cache.Insert(&info, testAttachmentURL(fmt.Sprint(i)))
	}
	first := testAttachment(0)
	if _, ok := cache.Get(first.MediaInfoV1); !ok {
		t.Fatal("missing first entry")
	}
	extra := testAttachment(limit)
	cache.Insert(&extra, testAttachmentURL("extra"))
	if len(cache.cache) > limit {
		t.Fatalf("cache grew to%d", len(cache.cache))
	}
	if _, ok := cache.Get(first.MediaInfoV1); !ok {
		t.Fatal("evicted recently used entry")
	}
	second := testAttachment(1)
	if _, ok := cache.Get(second.MediaInfoV1); ok {
		t.Fatal("did not evict least recently used entry")
	}
}
func TestAttachmentCacheRejectsOversizedURLAndSeparatesAccounts(t *testing.T) {
	cache := NewAttachmentCache()
	one := testAttachment(1)
	two := one
	two.UserLoginID = "9"
	cache.Insert(&one, testAttachmentURL("one"))
	cache.Insert(&two, testAttachmentURL("two"))
	a, _ := cache.Get(one.MediaInfoV1)
	b, _ := cache.Get(two.MediaInfoV1)
	if a == nil || b == nil || a.URL == b.URL {
		t.Fatal("account namespaces collided")
	}
	huge := testAttachment(3)
	cache.Insert(&huge, testAttachmentURL(strings.Repeat("x", 8193)))
	if _, ok := cache.Get(huge.MediaInfoV1); ok {
		t.Fatal("cached oversized URL")
	}
}
func TestNativeAckPreservesMissingMentionCount(t *testing.T) {
	previous := &discordgo.ReadState{ID: "2", LastMessageID: "10", MentionCount: 4}
	d := &DiscordClient{readStates: map[string]*discordgo.ReadState{"2": previous}}
	d.handleMessageAck(context.Background(), &discordgo.MessageAck{ChannelID: "2", MessageID: "11"}, false, nil)
	if d.readStates["2"].MentionCount != 4 || d.readStates["2"].LastMessageID != "11" {
		t.Fatal("partial ACK erased mention count or boundary")
	}
	zero := 0
	d.handleMessageAck(context.Background(), &discordgo.MessageAck{ChannelID: "2", MessageID: "12", MentionCount: &zero}, false, nil)
	if d.readStates["2"].MentionCount != 0 {
		t.Fatal("explicit zero ignored")
	}
	if previous.LastMessageID != "10" || previous.MentionCount != 4 {
		t.Fatal("mutated previously published state pointer")
	}
}
