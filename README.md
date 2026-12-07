# mautrix-discord

> [!CAUTION]
> This branch houses a work-in-progress rewrite of the bridge to interface with
> [Megabridge/"bridgev2"][bridgev2]. This branch is **NOT** ready for general
> consumption, especially for self-hosting.

[bridgev2]: https://github.com/mautrix/go/tree/38278ef37d199d3a9deba04b825a094eea6c1d10/bridgev2/unorganized-docs

A Matrix-Discord puppeting bridge based on [discordgo](https://github.com/bwmarrin/discordgo).

## Documentation
All setup and usage instructions are located on [docs.mau.fi]. Some quick links:

[docs.mau.fi]: https://docs.mau.fi/bridges/go/discord/index.html

* [Bridge setup](https://docs.mau.fi/bridges/go/setup.html?bridge=discord)
  (or [with Docker](https://docs.mau.fi/bridges/general/docker-setup.html?bridge=discord))
* Basic usage: [Authentication](https://docs.mau.fi/bridges/go/discord/authentication.html),
  [Relaying with webhooks](https://docs.mau.fi/bridges/go/discord/relay.html)

### Features & Roadmap
[ROADMAP.md](https://github.com/mautrix/discord/blob/main/ROADMAP.md)
contains a general overview of what is supported by the bridge.

## Discussion
Matrix room: [#discord:maunium.net](https://matrix.to/#/#discord:maunium.net)

### Embedded tuimessenger history request behavior

The integration's explicit adjacent-history path uses one native message request
per page, up to50 messages. One SDK history job is active per account, with at
most one context-cancellable waiting request. A cancelled waiter can be replaced
without its late cleanup removing the successor. The25-second budget includes
waiting; it is not an unlimited background queue. This corrects immediate
rejection of the next room while the previous room is still cancelling.

Explicit history can refresh a cold channel's metadata and, when needed, its
own private-thread membership. Original channel/guild/account checks and known
revocations remain authoritative, followed by the existing permission gate.
Warm metadata is reused. Guild role-membership lookup also observes the caller's
context. A cold private thread can require channel, own guild-member and own
thread-member reads before the message request; SDK retries can add HTTP attempts.
No membership join, read acknowledgement or message send is added.

When direct media is enabled, hashed user avatars use the existing lazy avatar
media URI instead of downloading during every new-author profile update. This
covers the SDK SendBatch profile path as well as the history preloop. Default
avatars, direct-media-off and URI-generation failures retain the existing fetch
fallback; this is not a claim that every cosmetic request is deferred.

An optional Matrix connector WrapNetworkHTTPTransport hook instruments final
REST/Gateway HTTP transports after TLS/proxy compilation and after proxy changes.
It does not change request headers, retries, cookies, TLS or Gateway framing.
Tuimessenger uses it for aggregate content-free request counters; socket frames
and clients outside that instrumented HTTP path remain outside their coverage.
All validation uses isolated synthetic transports, not live credentials/accounts.
