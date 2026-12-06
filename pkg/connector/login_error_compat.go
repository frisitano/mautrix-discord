package connector

import (
	"maps"
	"maunium.net/go/mautrix/bridgev2"
)

// Preserve the upstream wire error classification without requiring a newer SDK.
type loginErrorKind string

const (
	loginErrorKindUserInput   loginErrorKind = "user_input"
	loginErrorKindUserAccount loginErrorKind = "user_account"
	loginErrorKindRemoteLimit loginErrorKind = "remote_limit"
	loginErrorKindAbandoned   loginErrorKind = "abandoned"
	loginErrorKindUnsupported loginErrorKind = "unsupported"
)

func withLoginErrorKind(err bridgev2.RespError, kind loginErrorKind) bridgev2.RespError {
	err.ExtraData = maps.Clone(err.ExtraData)
	if err.ExtraData == nil {
		err.ExtraData = make(map[string]any)
	}
	err.ExtraData["com.beeper.login_error_kind"] = kind
	return err
}
