package connector

import (
	"context"
	"fmt"
	"go.mau.fi/mautrix-discord/pkg/discordid"

	"github.com/bwmarrin/discordgo"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
)

const threadPortalMode = "rooms-v1"

func portalMode(enabled bool) string {
	if enabled {
		return threadPortalMode
	}
	return ""
}

// A missing marker means the upstream, in-room Matrix thread representation.
// Changing representations is deliberately not a login refresh or migration.
func validatePortalMode(enabled bool, stored string) error {
	if stored != portalMode(enabled) {
		return fmt.Errorf("Discord portal representation differs from this login; use a fresh isolated login/database, not an implicit migration")
	}
	return nil
}

// In room-per-thread mode, actions require current channel/access evidence.
// A database routing row alone is not evidence of private-thread membership.
func (d *DiscordClient) requireNativeChannel(ctx context.Context, channelID string, writing bool) error {
	if channelID == "" {
		return fmt.Errorf("grouping spaces are not Discord message channels")
	}
	if !d.connector.Config.ThreadPortals {
		return nil
	}
	ch := d.channelWithID(ctx, channelID)
	if ch == nil {
		return fmt.Errorf("Discord channel access is not currently known")
	}
	if ch.GuildID == "" {
		return nil
	}
	if ch.Type == discordgo.ChannelTypeGuildCategory || isPostChannel(ch) {
		return fmt.Errorf("grouping spaces are not Discord message channels")
	}
	if !d.canSeeGuildChannel(ctx, ch) {
		return fmt.Errorf("Discord channel access is unavailable")
	}
	if writing && isThread(ch) {
		if ch.ThreadMetadata == nil || ch.ThreadMetadata.Archived || ch.ThreadMetadata.Locked {
			return fmt.Errorf("thread is archived, locked, or its state is unknown")
		}
		perms, err := d.Session.State.UserChannelPermissions(d.Session.State.User.ID, ch.ID)
		if err != nil || perms&discordgo.PermissionSendMessagesInThreads == 0 {
			return fmt.Errorf("thread send permission is unavailable")
		}
	}
	return nil
}

// Explicit membership loss overrides stale discordgo Channel.Member cache data.
func (d *DiscordClient) setThreadRevoked(id string, revoked bool) {
	d.threadAccessMu.Lock()
	defer d.threadAccessMu.Unlock()
	if revoked {
		if d.revokedThreads == nil {
			d.revokedThreads = make(map[string]bool)
		}
		d.revokedThreads[id] = true
	} else {
		delete(d.revokedThreads, id)
	}
}

func (d *DiscordClient) requireMessageTarget(portal *bridgev2.Portal, target *database.Message) error {
	if !d.connector.Config.ThreadPortals || target == nil {
		return nil
	}
	if target.Room != portal.PortalKey || target.ThreadRoot != "" {
		return fmt.Errorf("message belongs to another Discord portal or legacy thread representation")
	}
	return nil
}

// Explicit owned history may refresh a cold channel cache. A persisted portal
// does not itself grant access: all existing permission/private-member checks
// still run after this bounded metadata lookup. Known revocation wins.
func (d *DiscordClient) refreshHistoryChannel(ctx context.Context, p *bridgev2.Portal) error {
	channelID := discordid.ParseChannelPortalID(p.ID)
	if d.Session == nil || d.Session.State == nil || d.Session.State.User == nil {
		return fmt.Errorf("Discord session is not ready")
	}
	if !d.connector.Config.ThreadPortals {
		return nil
	}
	if p.Receiver != d.UserLogin.ID || channelID == "" {
		return fmt.Errorf("invalid history channel")
	}
	d.threadAccessMu.RLock()
	revoked := d.revokedThreads[channelID]
	d.threadAccessMu.RUnlock()
	if revoked {
		return fmt.Errorf("Discord channel access is unavailable")
	}
	ch := d.channelWithID(ctx, channelID)
	if ch == nil {
		fresh, err := d.Session.Channel(channelID, discordgo.WithContext(ctx))
		if err != nil {
			return d.tryWrappingError(ctx, err)
		}
		if fresh == nil || fresh.ID != channelID {
			return fmt.Errorf("Discord channel metadata mismatch")
		}
		meta, ok := p.Metadata.(*discordid.PortalMetadata)
		if !ok || meta.GuildID != fresh.GuildID {
			return fmt.Errorf("Discord channel ownership metadata mismatch")
		}
		if fresh.Type == discordgo.ChannelTypeGuildCategory || isPostChannel(fresh) {
			return fmt.Errorf("grouping spaces are not Discord message channels")
		}
		if err = d.Session.State.ChannelAdd(fresh); err != nil {
			return err
		}
		ch = fresh
	}
	if ch.Type == discordgo.ChannelTypeGuildPrivateThread && ch.Member == nil && !d.canSeeGuildChannel(ctx, ch) {
		self := d.Session.State.User.ID
		member, err := d.Session.ThreadMember(channelID, self, false, discordgo.WithContext(ctx))
		if err != nil {
			return d.tryWrappingError(ctx, err)
		}
		if member == nil || member.ID != channelID || member.UserID != self {
			return fmt.Errorf("Discord private-thread membership is unavailable")
		}
		copy := *ch
		copy.Member = member
		if err = d.Session.State.ChannelAdd(&copy); err != nil {
			return err
		}
	}
	return d.requireNativeChannel(ctx, channelID, false)
}
