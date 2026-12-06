package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/bwmarrin/discordgo"
	"go.mau.fi/mautrix-discord/pkg/discordauth"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
)

func TestEmbeddedLoginCompatibility(t *testing.T) {
	d := &DiscordConnector{}
	for _, flow := range d.GetLoginFlows() {
		if flow.Name == "" || flow.Description == "" {
			t.Fatalf("empty flow: %+v", flow)
		}
		// Constructing a flow is safe before credentials and must not prepare a
		// browser, HTTP request or gateway session (the machine flow is deferred).
		login, err := d.CreateLogin(context.Background(), &bridgev2.User{Log: zerolog.Nop()}, flow.ID)
		if err != nil {
			t.Fatal(err)
		}
		login.Cancel()
	}
	step := initialCredsStep("")
	if len(step.UserInputParams.Fields) != 2 || step.UserInputParams.Fields[1].Type != bridgev2.LoginInputFieldTypePassword {
		t.Fatal("lost secret password field")
	}
	verify := emailVerificationStep(false)
	if !reflect.DeepEqual(verify.UserInputParams.Fields[0].Options, []string{msgFieldEmailVerificationOptVerified}) {
		t.Fatal("changed email-verification wire choice")
	}
}

func TestEmbeddedLoginErrorKindSurvivesOldSDK(t *testing.T) {
	original := bridgev2.RespError{ErrCode: "TEST", Err: "synthetic", StatusCode: http.StatusBadRequest, ExtraData: map[string]any{"keep": true}}
	modified := withLoginErrorKind(original, loginErrorKindRemoteLimit)
	if _, exists := original.ExtraData["com.beeper.login_error_kind"]; exists {
		t.Fatal("mutated shared error")
	}
	data, err := json.Marshal(mautrix.RespError(modified))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"com.beeper.login_error_kind":"remote_limit"`) || !strings.Contains(string(data), `"keep":true`) {
		t.Fatalf("lost classification: %s", data)
	}
}

type settingsOnlyMatrix struct {
	bridgev2.MatrixConnector
	settings exhttp.ClientSettings
}

func (m settingsOnlyMatrix) GetHTTPClientSettings() exhttp.ClientSettings { return m.settings }

func TestEmbeddedProxyUsesExistingHTTPSettings(t *testing.T) {
	settings, err := exhttp.SensibleClientSettings.WithProxy("http://127.0.0.1:9999")
	if err != nil {
		t.Fatal(err)
	}
	d := &DiscordConnector{Bridge: &bridgev2.Bridge{Matrix: settingsOnlyMatrix{settings: settings}}}
	if !d.proxyConfigured() {
		t.Fatal("lost configured static proxy")
	}
	got, err := d.resolveHTTPClientSettings(context.Background(), "synthetic")
	if err != nil || got.ProxyAddress != settings.ProxyAddress {
		t.Fatal("changed proxy routing")
	}
}

func TestLoginErrorsNeverEchoProviderSecrets(t *testing.T) {
	const secret = "SYNTHETIC-CREDENTIAL-SENTINEL"
	cases := []error{
		errors.New(secret),
		errors.New("error from client: " + secret),
		discordauth.APIError{Message: secret, Code: discordauth.InvalidAuthenticationToken},
		&discordgo.RESTError{Response: &http.Response{StatusCode: 400}, ResponseBody: []byte(secret), Message: &discordgo.APIErrorMessage{Code: 50035, Message: secret}},
		&discordgo.RESTError{Response: &http.Response{StatusCode: 401}, ResponseBody: []byte(secret)},
		&discordgo.RESTError{Response: &http.Response{StatusCode: 429}, ResponseBody: []byte(secret)},
	}
	for _, input := range cases {
		var logs bytes.Buffer
		logger := zerolog.New(&logs)
		got := userVisibleLoginError(logger.WithContext(context.Background()), input)
		body, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(got.Error(), secret) || strings.Contains(string(body), secret) || strings.Contains(logs.String(), secret) {
			t.Fatalf("credential escaped error boundary: %s %s", body, logs.String())
		}
	}
}

func TestMFAInputDoesNotEchoUnknownSecrets(t *testing.T) {
	const secret = "SYNTHETIC-MFA-SENTINEL"
	_, err := mfaOptionToAuthenticator(secret)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("unknown MFA method echoed input")
	}
	_, err = mfaCodeStep(discordauth.AuthenticatorType(secret))
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatal("unknown MFA authenticator echoed input")
	}
	for _, method := range []string{string(mfaSms), string(mfaTotp), string(mfaBackup)} {
		if _, err = mfaOptionToAuthenticator(method); err != nil {
			t.Fatal(err)
		}
	}
}
