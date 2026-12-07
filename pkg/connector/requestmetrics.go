package connector

import (
	"github.com/bwmarrin/discordgo"
	"net/http"
)

// Wrap only the final compiled transports: retain the connector's TLS/proxy
// settings, cookie jars, retry behavior and Gateway HTTP/1.1 handshake.
func (d *DiscordConnector) wrapSessionRequestMetrics(session *discordgo.Session) {
	if d.Bridge == nil || session == nil {
		return
	}
	wrapper, ok := d.Bridge.Matrix.(interface {
		WrapNetworkHTTPTransport(http.RoundTripper) http.RoundTripper
	})
	if !ok {
		return
	}
	if session.Client != nil {
		session.Client.Transport = wrapper.WrapNetworkHTTPTransport(session.Client.Transport)
	}
	if session.GatewayHTTPClient != nil {
		session.GatewayHTTPClient.Transport = wrapper.WrapNetworkHTTPTransport(session.GatewayHTTPClient.Transport)
	}
}
