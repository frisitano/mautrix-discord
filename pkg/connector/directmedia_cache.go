// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"container/list"
	"strconv"
	"sync"
	"time"

	"go.mau.fi/mautrix-discord/pkg/discordid"
)

const attachmentCacheLife = 5 * time.Minute
const maxAttachmentCacheEntries = 1024
const maxAttachmentCacheURLBytes = 8192

type attachmentCacheEntry struct {
	Expiry  time.Time
	URL     string
	element *list.Element
}

func (ce *attachmentCacheEntry) IsExpired() bool {
	return time.Until(ce.Expiry) <= attachmentCacheLife
}

// attachmentCache tracks expiring attachment URLs from Discord. An
// attachmentCache is safe for concurrent use by multiple goroutines.
type attachmentCache struct {
	sync.RWMutex
	cache map[discordid.MediaInfoV1]attachmentCacheEntry
	order list.List
}

// Both cardinality and per-entry input size are bounded. URL caching is transient;
// it is not a persistent media library.

func NewAttachmentCache() *attachmentCache {
	return &attachmentCache{
		cache: make(map[discordid.MediaInfoV1]attachmentCacheEntry),
	}
}

func (ac *attachmentCache) Get(key discordid.MediaInfoV1) (*attachmentCacheEntry, bool) {
	ac.Lock()
	defer ac.Unlock()

	cached, ok := ac.cache[key]
	if !ok {
		return nil, false
	}

	if cached.IsExpired() {
		delete(ac.cache, key)
		ac.order.Remove(cached.element)
		return nil, false
	}

	ac.order.MoveToFront(cached.element)
	return &cached, true
}

func (ac *attachmentCache) Insert(info *discordid.MediaInfo, url string) {
	if info == nil || info.Type != discordid.DirectMediaTypeV1 || url == "" || len(url) > maxAttachmentCacheURLBytes {
		return
	}

	for _, value := range []string{string(info.UserLoginID), info.ChannelID, info.MessageID, info.AttachmentID} {
		if len(value) == 0 || len(value) > 20 {
			return
		}
		if id, err := strconv.ParseUint(value, 10, 64); err != nil || id == 0 {
			return
		}
	}
	expiry := normalizeAttachmentExpiry(parseAttachmentExpiryFromURL(url))

	ac.Lock()
	defer ac.Unlock()

	key := info.MediaInfoV1
	entry := attachmentCacheEntry{
		URL:    url,
		Expiry: expiry,
	}

	if expiry.IsZero() || entry.IsExpired() {
		if previous, ok := ac.cache[key]; ok {
			ac.order.Remove(previous.element)
			delete(ac.cache, key)
		}
		return
	}
	if previous, ok := ac.cache[key]; ok {
		entry.element = previous.element
		ac.order.MoveToFront(entry.element)
	} else {
		if len(ac.cache) >= maxAttachmentCacheEntries {
			oldest := ac.order.Back()
			delete(ac.cache, oldest.Value.(discordid.MediaInfoV1))
			ac.order.Remove(oldest)
		}
		entry.element = ac.order.PushFront(key)
	}
	ac.cache[key] = entry
}
