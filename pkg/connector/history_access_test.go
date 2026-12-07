package connector

import (
	"context"
	"fmt"
	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"io"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"net/http"
	"strings"
	"testing"
)

type historyMetadataTransport struct {
	t               *testing.T
	calls           []string
	channel, member string
	denied          bool
	beforeReturn    func()
}

func (x *historyMetadataTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	x.calls = append(x.calls, r.Method+" "+r.URL.Path)
	if r.Method != "GET" {
		x.t.Fatal("metadata changed native state")
	}
	status := 200
	body := x.channel
	if strings.HasSuffix(r.URL.Path, "/thread-members/1") {
		body = x.member
	}
	if x.denied {
		status = 403
		body = `{"code":50001,"message":"Missing Access"}`
	}
	if x.beforeReturn != nil {
		x.beforeReturn()
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}
func TestExplicitHistoryRefreshesColdMetadataWithoutGrantingAccess(t *testing.T) {
	for _, kind := range []string{"public", "private", "denied", "wrong-id", "wrong-guild", "wrong-member", "revoked", "revoked-during-get", "wrong-receiver", "dm"} {
		t.Run(kind, func(t *testing.T) {
			d := threadFixture(t, true)
			p := &bridgev2.Portal{Portal: &database.Portal{PortalKey: d.guildChannelPortalKey("30"), Metadata: &discordid.PortalMetadata{GuildID: "10"}}}
			typ := discordgo.ChannelTypeGuildText
			if kind == "private" || kind == "wrong-member" {
				typ = discordgo.ChannelTypeGuildPrivateThread
			}
			cid, gid, uid := "30", "10", "1"
			if kind == "dm" {
				gid = ""
				typ = discordgo.ChannelTypeDM
				p.Metadata = &discordid.PortalMetadata{}
			}
			if kind == "wrong-receiver" {
				p.Receiver = "other-account"
			}
			if kind == "wrong-id" {
				cid = "31"
			}
			if kind == "wrong-guild" {
				gid = "11"
			}
			if kind == "wrong-member" {
				uid = "2"
			}
			tr := &historyMetadataTransport{t: t, channel: fmt.Sprintf(`{"id":%q,"guild_id":%q,"type":%d,"parent_id":"20"}`, cid, gid, typ), member: fmt.Sprintf(`{"id":"30","user_id":%q}`, uid), denied: kind == "denied"}
			d.Session.Client = &http.Client{Transport: tr}
			if kind == "revoked-during-get" {
				tr.beforeReturn = func() { d.setThreadRevoked("30", true) }
			}
			if kind == "revoked" {
				d.setThreadRevoked("30", true)
			}
			e := d.refreshHistoryChannel(context.Background(), p)
			good := kind == "public" || kind == "private" || kind == "dm"
			if good {
				if e != nil {
					t.Fatal(e)
				}
				if e = d.requireNativeChannel(context.Background(), "30", false); e != nil {
					t.Fatal(e)
				}
			} else if e == nil {
				t.Fatal("invalid native metadata accepted")
			}
			if (kind == "revoked" || kind == "wrong-receiver") && len(tr.calls) != 0 {
				t.Fatal("revocation triggered network lookup")
			}
			if good {
				before := len(tr.calls)
				if e = d.refreshHistoryChannel(context.Background(), p); e != nil {
					t.Fatal(e)
				}
				if len(tr.calls) != before {
					t.Fatal("warm metadata fetched again")
				}
			}
			if len(tr.calls) > 2 {
				t.Fatal("unbounded metadata requests", tr.calls)
			}
		})
	}
}
