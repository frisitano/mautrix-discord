package connector

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

type contextTestTransport func(*http.Request) (*http.Response, error)

func (f contextTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestMessageContextRequiresExactOrderedTarget(t *testing.T) {
	makeBatch := func(ids ...string) *bridgev2.FetchMessagesResponse {
		b := &bridgev2.FetchMessagesResponse{}
		for _, native := range ids {
			b.Messages = append(b.Messages, &bridgev2.BackfillMessage{ID: networkid.MessageID(native)})
		}
		return b
	}
	if proof, err := validateMessageContext(makeBatch("1", "2", "3"), "2"); err != nil || len(proof) != 3 {
		t.Fatal(proof, err)
	}
	for _, batch := range []*bridgev2.FetchMessagesResponse{nil, makeBatch(), makeBatch("1", "3"), makeBatch("2", "2"), makeBatch("3", "2"), makeBatch("01", "2"), makeBatch("invalid", "2"), {Messages: []*bridgev2.BackfillMessage{nil}}} {
		if _, err := validateMessageContext(batch, "2"); err == nil {
			t.Fatal("invalid context accepted", batch)
		}
	}
	oversized := makeBatch()
	for range 51 {
		oversized.Messages = append(oversized.Messages, &bridgev2.BackfillMessage{ID: "2"})
	}
	if _, err := validateMessageContext(oversized, "2"); err == nil {
		t.Fatal("oversized context accepted")
	}
}
func TestMessageContextNativeResponseCheckedBeforeConversion(t *testing.T) {
	for _, body := range []string{`[{"id":"2","channel_id":"999","author":{"id":"2"}}]`, `[{"id":"2","channel_id":"30"}]`} {
		d := threadFixture(t, true)
		d.UserLogin.Metadata = &discordid.UserLoginMetadata{Token: "synthetic-token"}
		d.historyFetchSem = make(chan struct{}, 4)
		addChannel(t, d, &discordgo.Channel{ID: "30", GuildID: "10", Type: discordgo.ChannelTypeGuildText})
		calls := 0
		d.Session.Client = &http.Client{Transport: contextTestTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			q := r.URL.Query()
			if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/channels/30/messages") || q.Get("around") != "2" || q.Get("limit") != "50" || q.Get("before") != "" || q.Get("after") != "" {
				t.Fatal("invalid context request", r.Method, r.URL)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})}
		p := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "30", Receiver: "1"}, Metadata: &discordid.PortalMetadata{GuildID: "10"}}}
		ctx := context.WithValue(discordid.WithHistoryPage(context.Background()), messageContextKey{}, "2")
		if _, err := d.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: p, Count: 50}); err == nil || calls != 1 {
			t.Fatal("malformed context reached conversion", err, calls)
		}
		if len(d.historyFetchSem) != 0 {
			t.Fatal("context semaphore leaked")
		}
	}
}
func TestMessageContextRejectsWrongOwnerBeforeRequest(t *testing.T) {
	d := threadFixture(t, true)
	d.UserLogin.Metadata = &discordid.UserLoginMetadata{Token: "synthetic-token"}
	p := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "30", Receiver: "foreign"}}}
	if _, _, _, _, err := d.GetMessageContext(context.Background(), p, "2"); err == nil {
		t.Fatal("foreign owner accepted")
	}
	for _, native := range []string{"0", "-1", "01", "not-an-id"} {
		if _, _, _, _, err := d.GetMessageContext(context.Background(), p, native); err == nil {
			t.Fatal("invalid context native ID accepted", native)
		}
	}
}
