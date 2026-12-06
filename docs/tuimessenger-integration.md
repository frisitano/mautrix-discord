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
and separately-labelled select options are unavailable in that SDK. MFA wire
values remain the supported raw sms/totp/backup options. Error classifications
remain in `com.beeper.login_error_kind` response JSON using the SDK's existing
extra-data support. Static HTTP/proxy settings remain owned by the existing
Matrix connector; the newer framework's dynamic proxy-discovery API is not
available. No proxy, browser, login, account or gateway is started by compiling.

The hardened Brotli1.2.7 and Gorilla WebSocket masking-fix pins are retained.
Tests must use synthetic payloads and fake transports. Do not run the imported
meowcord integration tests against a real account, browser or keychain. Running
the standard bridge executable is not part of this prototype validation.

## Work in progress

- Embed the factory as an explicitly enabled network; keep it out of defaults.
- Bound attachment URL caching and preserve partial native ACK mention counts.
- Prove normal-message and thread routing, original targets and account isolation.
- Validate login cancellation/redaction and lifecycle behavior without credentials.
- Run fake native/bridge/store/client/UI paths and review the exact final branch.

No live credentials or existing user databases belong in this repository.
