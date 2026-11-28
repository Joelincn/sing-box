package httpmask

import (
	"encoding/base64"
	"net"
	"net/url"
	"strings"
)

const (
	// tunnelEarlyDataQueryKey carries the client's KIP ClientHello inside the
	// tunnel authorize/upgrade request, so the server can answer with its
	// ServerHello in the response headers and the session is ready one round
	// trip earlier.
	tunnelEarlyDataQueryKey = "ed"
	// tunnelEarlyDataHeader carries the server's KIP ServerHello back to the
	// client (base64 RawURLEncoding).
	tunnelEarlyDataHeader = "X-Sudoku-Early"
)

// ClientEarlyHandshake describes the client half of the early handshake:
// RequestPayload is embedded in the upgrade request, HandleResponse consumes
// the server's reply, and WrapConn turns the raw tunnel into the session conn.
type ClientEarlyHandshake struct {
	RequestPayload []byte
	HandleResponse func(payload []byte) error
	Ready          func() bool
	WrapConn       func(raw net.Conn) (net.Conn, error)
}

// applyEarlyHandshakeOrUpgrade finishes tunnel establishment: when the early
// handshake completed it wraps the conn with the session keys, otherwise it
// falls back to running the handshake over the established stream.
func applyEarlyHandshakeOrUpgrade(raw net.Conn, opts TunnelDialOptions) (net.Conn, error) {
	out := raw
	if opts.EarlyHandshake != nil && opts.EarlyHandshake.WrapConn != nil &&
		(opts.EarlyHandshake.Ready == nil || opts.EarlyHandshake.Ready()) {
		wrapped, err := opts.EarlyHandshake.WrapConn(raw)
		if err != nil {
			return nil, err
		}
		if wrapped != nil {
			out = wrapped
		}
		return out, nil
	}
	if opts.Upgrade != nil {
		wrapped, err := opts.Upgrade(raw)
		if err != nil {
			return nil, err
		}
		if wrapped != nil {
			out = wrapped
		}
	}
	return out, nil
}

// setEarlyDataQuery appends the base64 payload as the "ed" query parameter.
func setEarlyDataQuery(rawURL string, payload []byte) (string, error) {
	if len(payload) == 0 {
		return rawURL, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set(tunnelEarlyDataQueryKey, base64.RawURLEncoding.EncodeToString(payload))
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// decodeEarlyDataHeader decodes the server's early-handshake response header.
func decodeEarlyDataHeader(value string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimSpace(value))
}
