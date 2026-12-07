package connector

import (
	"context"
	"gopkg.in/yaml.v3"
	"io"
	"maunium.net/go/mautrix/event"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-discord/pkg/connector/discorddb"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

type denyTransport struct{ t *testing.T }

func (d denyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	d.t.Errorf("unexpected network request: %s", r.URL.Path)
	return nil, context.Canceled
}

func threadFixture(t *testing.T, mode bool) *DiscordClient {
	t.Helper()
	raw, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "fixture.db"), "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	db := discorddb.New(raw, zerolog.Nop())
	if err = db.Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	sess, err := discordgo.New("synthetic-token-not-a-credential")
	if err != nil {
		t.Fatal(err)
	}
	sess.Client = &http.Client{Transport: denyTransport{t}}
	sess.State.User = &discordgo.User{ID: "1"}
	guild := &discordgo.Guild{ID: "10", OwnerID: "9", Roles: []*discordgo.Role{{ID: "10", Permissions: discordgo.PermissionViewChannel | discordgo.PermissionSendMessagesInThreads}}, Members: []*discordgo.Member{{GuildID: "10", User: &discordgo.User{ID: "1"}}}}
	if err = sess.State.GuildAdd(guild); err != nil {
		t.Fatal(err)
	}
	bridge := &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{SplitPortals: true}}
	cfg := Config{}
	if err := yaml.Unmarshal([]byte(ExampleConfig), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.ThreadPortals = mode
	return &DiscordClient{connector: &DiscordConnector{DB: db, Bridge: bridge, Config: cfg}, Session: sess, UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "1"}}}
}
func addChannel(t *testing.T, d *DiscordClient, ch *discordgo.Channel) {
	t.Helper()
	if err := d.Session.State.ChannelAdd(ch); err != nil {
		t.Fatal(err)
	}
}

func TestThreadPortalRoutingAndAccountIdentity(t *testing.T) {
	ctx := context.Background()
	d := threadFixture(t, true)
	parent := &discordgo.Channel{ID: "20", GuildID: "10", Type: discordgo.ChannelTypeGuildText, Name: "general"}
	thread := &discordgo.Channel{ID: "30", GuildID: "10", ParentID: "20", Type: discordgo.ChannelTypeGuildPublicThread, Name: "discussion", ThreadMetadata: &discordgo.ThreadMetadata{}}
	addChannel(t, d, parent)
	addChannel(t, d, thread)
	route, err := d.Route(ctx, "30")
	if err != nil {
		t.Fatal(err)
	}
	if route.PortalChannelID != "30" || route.PortalKey.ID != "30" || route.PortalKey.Receiver != "1" || !route.ThreadPortal || route.FromThreadRootMessageID() != nil {
		t.Fatalf("incorrect native thread route: %+v", route)
	}
	// Exercise the persisted mapping route with the channel absent from State.
	_ = d.Session.State.ChannelRemove(thread)
	route, err = d.Route(ctx, "30")
	if err != nil || route.PortalChannelID != "30" || route.PortalKey.Receiver != "1" {
		t.Fatalf("persisted route: %+v %v", route, err)
	}
	if err = d.requireNativeChannel(ctx, "30", false); err == nil {
		t.Fatal("DB routing metadata granted absent channel access")
	}
	d.connector.Config.ThreadPortals = false
	route, err = d.Route(ctx, "30")
	if err != nil || route.PortalChannelID != "20" || route.FromThreadRootMessageID() == nil {
		t.Fatal("legacy routing changed")
	}
}
func TestThreadPortalAccessAndSpaces(t *testing.T) {
	d := threadFixture(t, true)
	ctx := context.Background()
	ch := &discordgo.Channel{ID: "30", GuildID: "10", ParentID: "20", Type: discordgo.ChannelTypeGuildPrivateThread, ThreadMetadata: &discordgo.ThreadMetadata{}}
	addChannel(t, d, ch)
	if d.requireNativeChannel(ctx, "30", false) == nil {
		t.Fatal("private thread without membership allowed")
	}
	ch.Member = &discordgo.ThreadMember{ID: "30", UserID: "1"}
	addChannel(t, d, ch)
	if err := d.requireNativeChannel(ctx, "30", true); err != nil {
		t.Fatal(err)
	}
	d.setThreadRevoked("30", true)
	if d.requireNativeChannel(ctx, "30", false) == nil {
		t.Fatal("stale membership survives explicit removal")
	}
	d.setThreadRevoked("30", false)
	ch.ThreadMetadata.Archived = true
	if d.requireNativeChannel(ctx, "30", true) == nil {
		t.Fatal("archived thread auto-writable")
	}
	if err := d.requireNativeChannel(ctx, "30", false); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", string(discordid.MakeChannelSpacePortalID("20")), string(discordid.MakeGuildPortalIDWithID("10"))} {
		if d.requireNativeChannel(ctx, discordid.ParseChannelPortalID(networkid.PortalID(id)), true) == nil {
			t.Fatal("space became native action target")
		}
	}
}
func TestThreadPortalModeCannotMigrateLogin(t *testing.T) {
	for _, tc := range []struct {
		enabled bool
		stored  string
		valid   bool
	}{{false, "", true}, {true, threadPortalMode, true}, {true, "", false}, {false, threadPortalMode, false}, {true, "unknown", false}} {
		if (validatePortalMode(tc.enabled, tc.stored) == nil) != tc.valid {
			t.Fatalf("mode %+v", tc)
		}
	}
}

type requestRecorder struct{ requests []string }

func (r *requestRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.requests = append(r.requests, req.Method+" "+req.URL.Path)
	body := "{}"
	if req.Method == "GET" {
		body = "[]"
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}
func TestThreadPortalAckDeleteAndHistoryUseNativeThread(t *testing.T) {
	d := threadFixture(t, true)
	ctx := context.Background()
	d.UserLogin.Metadata = &discordid.UserLoginMetadata{Token: "synthetic-not-live", PortalMode: threadPortalMode}
	ch := &discordgo.Channel{ID: "30", GuildID: "10", ParentID: "20", Type: discordgo.ChannelTypeGuildPublicThread, ThreadMetadata: &discordgo.ThreadMetadata{}}
	addChannel(t, d, ch)
	recorder := &requestRecorder{}
	d.Session.Client = &http.Client{Transport: recorder}
	d.historyFetchSem = make(chan struct{}, 4)
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: d.guildChannelPortalKey("30"), Metadata: &discordid.PortalMetadata{GuildID: "10"}}, Log: zerolog.Nop()}
	target := &database.Message{ID: "40", Room: portal.PortalKey}
	if err := d.HandleMatrixReadReceipt(ctx, &bridgev2.MatrixReadReceipt{Portal: portal, ExactMessage: target}); err != nil {
		t.Fatal(err)
	}
	if err := d.HandleMatrixMessageRemove(ctx, &bridgev2.MatrixMessageRemove{MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Portal: portal}, TargetMessage: target}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: portal, Count: 10}); err != nil {
		t.Fatal(err)
	}
	want := []string{"POST /api/v9/channels/30/messages/40/ack", "DELETE /api/v9/channels/30/messages/40", "GET /api/v9/channels/30/messages"}
	if !slices.Equal(recorder.requests, want) {
		t.Fatalf("wrong native targets: %v", recorder.requests)
	}
	before := len(recorder.requests)
	wrong := *target
	wrong.Room = d.guildChannelPortalKey("20")
	if d.HandleMatrixReadReceipt(ctx, &bridgev2.MatrixReadReceipt{Portal: portal, ExactMessage: &wrong}) == nil {
		t.Fatal("cross-channel ACK accepted")
	}
	wrong = *target
	wrong.Room.Receiver = "2"
	if d.HandleMatrixMessageRemove(ctx, &bridgev2.MatrixMessageRemove{MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Portal: portal}, TargetMessage: &wrong}) == nil {
		t.Fatal("cross-account delete accepted")
	}
	if len(recorder.requests) != before {
		t.Fatal("invalid target reached HTTP")
	}
}
func TestThreadPortalHierarchy(t *testing.T) {
	d := threadFixture(t, true)
	ctx := context.Background()
	parent := &discordgo.Channel{ID: "20", GuildID: "10", Type: discordgo.ChannelTypeGuildText, Name: "general"}
	addChannel(t, d, parent)
	topic := &discordgo.Channel{ID: "30", GuildID: "10", ParentID: "20", Type: discordgo.ChannelTypeGuildPublicThread, Name: "topic"}
	addChannel(t, d, topic)
	info, err := d.getChannelChatInfo(ctx, parent)
	if err != nil {
		t.Fatal(err)
	}
	if info.ParentID == nil || *info.ParentID != discordid.MakeChannelSpacePortalID("20") {
		t.Fatal("main chat has no channel group")
	}
	info, err = d.getChannelChatInfo(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	if info.ParentID == nil || *info.ParentID != discordid.MakeChannelSpacePortalID("20") {
		t.Fatal("thread not grouped with main")
	}
	wrapper := &bridgev2.Portal{Portal: &database.Portal{PortalKey: d.channelSpacePortalKey("20")}}
	info, err = d.GetChatInfo(ctx, wrapper)
	if err != nil {
		t.Fatal(err)
	}
	if *info.Type != database.RoomTypeSpace || info.CanBackfill || *info.ParentID != discordid.MakeGuildPortalIDWithID("10") {
		t.Fatal("invalid wrapper space")
	}
	parent.Type = discordgo.ChannelTypeGuildForum
	addChannel(t, d, parent)
	info, err = d.getChannelChatInfo(ctx, parent)
	if err != nil || *info.Type != database.RoomTypeSpace || info.CanBackfill {
		t.Fatal("forum is not a non-message grouping space")
	}
	info, err = d.getChannelChatInfo(ctx, topic)
	if err != nil || *info.ParentID != "20" {
		t.Fatal("forum post has incorrect parent")
	}
}

func TestThreadPortalLegacyBackfillAndReactionOwnershipFailBeforeRequest(t *testing.T) {
	d := threadFixture(t, true)
	ctx := context.Background()
	d.UserLogin.Metadata = &discordid.UserLoginMetadata{Token: "synthetic-not-live", PortalMode: threadPortalMode}
	addChannel(t, d, &discordgo.Channel{ID: "30", GuildID: "10", ParentID: "20", Type: discordgo.ChannelTypeGuildPublicThread, ThreadMetadata: &discordgo.ThreadMetadata{}})
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: d.guildChannelPortalKey("30"), Metadata: &discordid.PortalMetadata{GuildID: "10"}}}
	if _, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: portal, ThreadRoot: "40", Count: 10}); err == nil {
		t.Fatal("legacy thread root could redirect backfill")
	}
	removal := &bridgev2.MatrixReactionRemove{MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Portal: portal}, TargetReaction: &database.Reaction{Room: d.guildChannelPortalKey("20"), MessageID: "40"}}
	if d.HandleMatrixReactionRemove(ctx, removal) == nil {
		t.Fatal("cross-portal reaction removal accepted")
	}
}
func TestThreadPortalDeletionScope(t *testing.T) {
	d := threadFixture(t, true)
	wrapper := makeChatDelete(d.channelSpacePortalKey("20"), time.Now(), true, true)
	thread := makeChatDelete(d.guildChannelPortalKey("30"), time.Now(), true, false)
	if wrapper.PortalKey.ID != discordid.MakeChannelSpacePortalID("20") || wrapper.PortalKey.Receiver != "1" || !wrapper.Children || !wrapper.OnlyForMe {
		t.Fatal("parent deletion must remove its own account-scoped hierarchy")
	}
	if thread.PortalKey.ID != "30" || thread.Children || thread.PortalKey.Receiver != "1" {
		t.Fatal("thread deletion must not remove parent/siblings")
	}
}

func TestAllJoinedGuildDiscoveryUsesOnlyMembershipState(t *testing.T) {
	d := threadFixture(t, true)
	d.UserLogin.Metadata = &discordid.UserLoginMetadata{}
	d.connector.Config.Guilds.AllJoined = true
	if !d.guildIsBridged("10") || !d.bridgedGuildIDsHas("10") {
		t.Fatal("joined guild missing")
	}
	if d.guildIsBridged("999") {
		t.Fatal("unknown guild treated as joined")
	}
	if err := d.Session.State.GuildAdd(&discordgo.Guild{ID: "11", Unavailable: true}); err != nil {
		t.Fatal(err)
	}
	if d.guildIsBridged("11") || d.bridgedGuildIDsHas("11") {
		t.Fatal("unavailable guild triggered discovery")
	}
	if err := d.Session.State.GuildRemove(&discordgo.Guild{ID: "10"}); err != nil {
		t.Fatal(err)
	}
	if d.guildIsBridged("10") || d.bridgedGuildIDsHas("10") {
		t.Fatal("departed guild retained automatic membership")
	}
	d.connector.Config.Guilds.BridgingGuildIDs = []string{"12"}
	if !d.guildIsBridged("12") {
		t.Fatal("explicit selection changed")
	}
}
func (d *DiscordClient) bridgedGuildIDsHas(id string) bool {
	_, ok := d.bridgedGuildIDs()[id]
	return ok
}

func TestAllJoinedConcurrentAvailability(t *testing.T) {
	d := threadFixture(t, true)
	d.UserLogin.Metadata = &discordid.UserLoginMetadata{}
	d.connector.Config.Guilds.AllJoined = true
	guild, err := d.Session.State.Guild("10")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; i < 1000; i++ {
			d.Session.State.Lock()
			guild.Unavailable = i%2 == 0
			d.Session.State.Unlock()
		}
	})
	for range 1000 {
		_ = d.guildIsBridged("10")
		_ = d.bridgedGuildIDs()
	}
	wg.Wait()
}
