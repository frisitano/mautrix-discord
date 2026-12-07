package connector

import (
	"context"
	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordid"
	"go.mau.fi/mautrix-discord/pkg/msgconv"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
	"testing"
)

type lazyAvatarMatrix struct {
	bridgev2.MatrixConnector
	calls int
	t     *testing.T
}

func (m *lazyAvatarMatrix) GenerateContentURI(_ context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	info, e := discordid.ParseAvatarMediaID(mediaID)
	if e != nil {
		m.t.Fatal(e)
	}
	if info.Avatar != "avatar-hash" {
		m.t.Fatal("avatar changed")
	}
	m.calls++
	return "mxc://fixture/lazy-avatar", nil
}
func TestDirectAvatarsDoNotBlockHistoryProfileRefresh(t *testing.T) {
	d := threadFixture(t, true)
	matrix := &lazyAvatarMatrix{t: t}
	d.connector.Bridge.Matrix = matrix
	d.connector.MsgConv = &msgconv.MessageConverter{DirectMedia: true}
	for range 50 {
		avatar := d.makeUserAvatar(context.Background(), &discordgo.User{ID: "2", Avatar: "avatar-hash"})
		if avatar.Get != nil || avatar.MXC != "mxc://fixture/lazy-avatar" {
			t.Fatal("profile still downloads avatar")
		}
		uri, _, e := avatar.Reupload(context.Background(), nil, [32]byte{}, "")
		if e != nil || uri == "" {
			t.Fatal(e)
		}
	}
	if matrix.calls != 50 {
		t.Fatal("lazy profile identity missing")
	}
}
