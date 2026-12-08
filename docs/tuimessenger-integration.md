# Tuimessenger integration branch

This is an isolated, credential-free prototype fork based on upstream
`da8bbecf63f497b6e41420a53d6e6763ec4015ac` (`megadiscord`). It is not an
upstream release or a live-account compatibility claim. Discord's policy warning
and upstream work-in-progress warning still apply.

## Existing-framework compatibility

The integration branch targets Go1.26.11, mautrix0.33.0 and go-util0.11.1,
matching the embedded application's existing connectors. It does not require
experimental JSON or an automatic toolchain download. English login text is
converted at source to the older string API; localization-key/autofill metadata
and separately-labelled select options are unavailable in that SDK. MFA choices use the supported English select strings, mapped to the native
sms/totp/backup authenticator types. Error classifications
remain in `com.beeper.login_error_kind` response JSON using the SDK's existing
extra-data support. Static HTTP/proxy settings remain owned by the existing
Matrix connector; the newer framework's dynamic proxy-discovery API is not
available. No proxy, browser, login, account or gateway is started by compiling.

The hardened Brotli1.2.7 and Gorilla WebSocket masking-fix pins are retained.
Tests must use synthetic payloads and fake transports. Do not run the imported
meowcord integration tests against a real account, browser or keychain. Running
the standard bridge executable is not part of this prototype validation.

## Prototype changes

- The embedding factory is explicitly selected and remains out of default networks.
- Implemented: transient1024-entry LRU URL cache,8192-byte URL bound and numeric identity bounds; account-bearing cache keys retained.
- Implemented: partial native ACK preserves absent/null mention counts, accepts explicit zero and publishes a copied state. Unexpected ACK response token contents are no longer logged.
- The upstream fixed-date expiry test had expired by the inspection date; deterministic injected-time coverage preserves the production expired-URL rejection.
- Synthetic routing/hierarchy/access and native ACK/delete/history target tests cover account-split thread portals.
- Login-flow construction/cancellation is tested without a session or credentials.
- Broader app short tests and exact-branch review remain release evidence, not live-account validation.

No live credentials or existing user databases belong in this repository.

## Implemented thread-room representation

`thread_portals: true` is an opt-in, fresh-login representation. The embedding
factory enables it and requires `split_portals`, so each account owns its own
portal hierarchy. Missing login metadata means the upstream Matrix-thread mode;
loading or refreshing that login in the other mode is rejected. `CopyFrom`
retains the existing representation. There is no migration or history rewrite.

A guild is a real grouping space. A text/news channel has a namespaced
`~channel:<native ID>` grouping space containing its ordinary main chat and real
thread chats. A forum/media channel itself is a space containing post chats.
Only native channel IDs become action targets; grouping IDs never become REST
channel IDs. Thread routes retain native parent/root metadata but omit the
Matrix `m.thread` relation. Thread ID and starter-message ID remain distinct.

Known thread create/update/list events publish normal chat resyncs. Thread
removal deletes only that thread; text/news parent removal deletes its own
wrapper hierarchy, while category removal only detaches children. Partial list
syncs do not imply deletion. Discovery covers accessible channels and threads
already supplied by the gateway/state, not automatic private-thread joins or
unbounded archived-thread enumeration. Newly visible parent channels refresh
both wrapper metadata and their main chat.

Actions/backfill require known current access. Unknown permission calculations
fail closed. Private threads require own membership or ManageThreads; explicit
membership removal overrides stale library cache evidence. Archived/locked or
unknown-state threads cannot be sent into automatically. History/read ACKs can
still operate on accessible archived threads. Legacy Matrix-thread redirects
are rejected in room-per-thread mode, and reply/edit/reaction/delete/ACK targets
must belong to the exact original account and portal. Incoming ACKs omit a
Matrix-thread root in this mode. These checks do not erase previously cached
content or revoke already accepted remote operations/CDN URLs.

Existing native text, formatted text, replies, edits, deletion, reactions,
attachments, stickers, profiles and history conversion stay on upstream
bridgev2 paths. Synthetic tests prove selected routing, access, native ACK,
delete/history request paths and hierarchy semantics; they do not certify all
inherited functionality or real Discord acceptance. No voice/video calling,
new forum-post creation, full archived-thread discovery or representation
migration is implemented. Logout retains upstream disconnect/local-removal
semantics, not a promise of remote token revocation.

Concurrent transaction nonces are now monotonic within one process, including
multiple sends in one millisecond and local clock rollback. This is not global
cross-process uniqueness. Native rate-limit/backoff, gateway reconnect and
required-action handling remain upstream-owned; no retry escalation, bypass or
stealth mechanism was added.

## Credential boundary

Login errors use fixed user-facing messages and numeric status/code fields. Raw
provider bodies, nested field errors, transport errors, CAPTCHA extraction JS
and unexpected ACK token values are not attached to these connector login
responses/logs. Synthetic sentinel coverage checks both serialized responses
and logger output. This is a bounded connector-boundary audit, not a guarantee
about arbitrary debug instrumentation or every dependency. No real token was
used; stored-token ownership, keychain behaviour and remote session revocation
remain unvalidated. Normal bridgev2 login metadata still persists an operator-
provided token when a login is explicitly performed; this prototype does not
change it into an encrypted secrets vault.

## Joined-server discovery

The optional `guilds.all_joined` mode includes already-joined available guilds
from the authenticated session state. It performs no search or join request.
READY discovery and subsequent GuildCreate processing use the same serialized
guild sync, so a burst of guild events does not fan out simultaneous metadata
syncs. Unavailable guilds wait for an available GuildCreate; confirmed departure
retains the existing account-scoped guild deletion path. Explicit/saved guild
selections remain supported.

The embedding application enables all-joined discovery and sets automatic
initial/catch-up history limits to zero. Manual backfill tasks remain available
for the existing per-room paginated history path. Discovery still creates local
room/state metadata and retains normal upstream subscription behaviour; it is
not a zero-traffic or zero-resource mode. History requests remain bounded by
the manual page and existing native rate-limit mechanisms.

## Existing caption-part identities during history

An attachment/caption update can rename the stored base part to the native
attachment ID while retaining its original Matrix event ID. Native history may
convert the same caption back into a single base part. Before missing-part
filtering, both bounded history and recovery resolve that fetched representation
to the existing part only when there is one merged base part and one numeric
attachment mapping with the expected original base event ID, native message,
portal/account, native and Matrix sender, millisecond timestamp and thread root.
Verification and returned page IDs use that resolved representation too.

The stored part and event IDs are never rewritten, and a resolved existing part
is not submitted as a new SDK batch event. Named/unsupported parts keep their
normal path. Multipart ambiguity, a different owner or a mismatched identity
still fails conservatively. This is compatibility with the converter's existing
edit representation, not permission to reuse a foreign mapping or repair a
private database. Request/page limits and read/activity policy are unchanged.
