package httpmask

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	mrand "math/rand"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gobwas/ws"
)

// applyWSHeaders mirrors upstream: the WebSocket upgrade request carries only
// browser-like headers plus the Sudoku tunnel markers. Host and Connection are
// left to the websocket dialer — setting them here emits duplicate headers
// (two Host, Connection: keep-alive alongside Upgrade) and the server drops the
// connection without a response.
func applyWSHeaders(h http.Header, host string) {
	if h == nil {
		return
	}
	r := rngPool.Get().(*mrand.Rand)
	ua := userAgents[r.Intn(len(userAgents))]
	accept := accepts[r.Intn(len(accepts))]
	lang := acceptLanguages[r.Intn(len(acceptLanguages))]
	enc := acceptEncodings[r.Intn(len(acceptEncodings))]
	rngPool.Put(r)

	h.Set("User-Agent", ua)
	h.Set("Accept", accept)
	h.Set("Accept-Language", lang)
	h.Set("Accept-Encoding", enc)
	h.Set("Cache-Control", "no-cache")
	h.Set("Pragma", "no-cache")
	h.Set("X-Sudoku-Tunnel", string(TunnelModeWS))
	h.Set("X-Sudoku-Version", "1")
}

// normalizeWSSchemeFromAddress resolves ws/wss scheme and host from a server address.
func normalizeWSSchemeFromAddress(serverAddress string, tlsEnabled bool) (string, string) {
	addr := strings.TrimSpace(serverAddress)
	if strings.Contains(addr, "://") {
		if u, err := url.Parse(addr); err == nil && u != nil {
			switch strings.ToLower(strings.TrimSpace(u.Scheme)) {
			case "ws":
				return "ws", u.Host
			case "wss":
				return "wss", u.Host
			}
		}
	}
	if tlsEnabled {
		return "wss", addr
	}
	return "ws", addr
}

func normalizeWSDialTarget(serverAddress string, tlsEnabled bool, hostOverride string) (scheme, urlHost, dialAddr, serverName string, err error) {
	scheme, addr := normalizeWSSchemeFromAddress(serverAddress, tlsEnabled)

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		// Allow ws(s)://host without port.
		if strings.Contains(addr, ":") {
			return "", "", "", "", fmt.Errorf("invalid server address %q: %w", serverAddress, err)
		}
		host, port = addr, "80"
		if scheme == "wss" {
			port = "443"
		}
	}

	// Reuse the HTTP dial target resolver: it handles hostOverride,
	// port override, scheme selection and SNI trimming.
	resolvedScheme, resolvedURLHost, resolvedDialAddr, resolvedServerName, err := normalizeHTTPDialTarget(net.JoinHostPort(host, port), tlsEnabled, hostOverride)
	if err != nil {
		return "", "", "", "", err
	}
	_ = resolvedScheme
	return scheme, resolvedURLHost, resolvedDialAddr, resolvedServerName, nil
}

// dialWSGobwas establishes a bidirectional stream over a WebSocket tunnel
// using gobwas/ws (same library as upstream Mihomo). Path is
// joinPathRoot(opts.PathRoot, "/ws"); TLS follows opts.TLSEnabled.
func dialWSGobwas(ctx context.Context, serverAddress string, opts TunnelDialOptions) (net.Conn, error) {
	if opts.DialContext == nil {
		return nil, fmt.Errorf("httpmask: DialContext is nil")
	}

	scheme, urlHost, dialAddr, serverName, err := normalizeWSDialTarget(serverAddress, opts.TLSEnabled, opts.HostOverride)
	if err != nil {
		return nil, err
	}

	httpScheme := "http"
	if scheme == "wss" {
		httpScheme = "https"
	}
	headerHost := canonicalHeaderHost(urlHost, httpScheme)

	u := &url.URL{
		Scheme: scheme,
		Host:   urlHost,
		Path:   joinPathRoot(opts.PathRoot, "/ws"),
	}

	auth := newTunnelAuth(opts.AuthKey, 0)

	header := make(http.Header)
	applyWSHeaders(header, headerHost)
	if auth != nil {
		if token := auth.token(TunnelModeWS, http.MethodGet, "/ws", time.Now()); token != "" {
			header.Set("Authorization", "Bearer "+token)
			q := u.Query()
			q.Set(tunnelAuthQueryKey, token)
			u.RawQuery = q.Encode()
		}
	}

	if opts.EarlyHandshake != nil && len(opts.EarlyHandshake.RequestPayload) > 0 {
		rawURL, err := setEarlyDataQuery(u.String(), opts.EarlyHandshake.RequestPayload)
		if err != nil {
			return nil, err
		}
		parsed, err := url.Parse(rawURL)
		if err != nil {
			return nil, err
		}
		u = parsed
	}

	d := ws.Dialer{
		Host:   headerHost,
		Header: ws.HandshakeHeaderHTTP(header),
		OnHeader: func(key, value []byte) error {
			if !strings.EqualFold(string(key), tunnelEarlyDataHeader) ||
				opts.EarlyHandshake == nil || opts.EarlyHandshake.HandleResponse == nil {
				return nil
			}
			decoded, err := decodeEarlyDataHeader(string(value))
			if err != nil {
				return err
			}
			return opts.EarlyHandshake.HandleResponse(decoded)
		},
		NetDial: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			if addr == urlHost {
				addr = dialAddr
			}
			return opts.DialContext(dialCtx, network, addr)
		},
	}
	if scheme == "wss" {
		tlsConfig := &tls.Config{
			ServerName: serverName,
			MinVersion: tls.VersionTLS12,
		}
		d.TLSClient = func(conn net.Conn, hostname string) net.Conn {
			return tls.Client(conn, tlsConfig)
		}
	}

	conn, br, _, err := d.Dial(ctx, u.String())
	if err != nil {
		return nil, err
	}

	if br != nil && br.Buffered() > 0 {
		pre := make([]byte, br.Buffered())
		_, _ = io.ReadFull(br, pre)
		conn = newPreBufferedConn(conn, pre)
	}

	return newWSStreamConn(conn, ws.StateClientSide), nil
}
