package httpmask

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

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
	httpScheme := "http"
	if scheme == "wss" {
		httpScheme = "https"
	}
	_ = httpScheme
	resolvedScheme, resolvedURLHost, resolvedDialAddr, resolvedServerName, err := normalizeHTTPDialTarget(net.JoinHostPort(host, port), tlsEnabled, hostOverride)
	if err != nil {
		return "", "", "", "", err
	}
	_ = resolvedScheme
	return scheme, resolvedURLHost, resolvedDialAddr, resolvedServerName, nil
}

// dialWS establishes a bidirectional stream over a WebSocket tunnel.
// Path is joinPathRoot(opts.PathRoot, "/ws"); TLS follows opts.TLSEnabled.
func dialWS(ctx context.Context, serverAddress string, opts TunnelDialOptions) (net.Conn, error) {
	scheme, urlHost, dialAddr, serverName, err := normalizeWSDialTarget(serverAddress, opts.TLSEnabled, opts.HostOverride)
	if err != nil {
		return nil, err
	}

	httpScheme := "http"
	if scheme == "wss" {
		httpScheme = "https"
	}
	headerHost := canonicalHeaderHost(urlHost, httpScheme)

	u := (&url.URL{
		Scheme: scheme,
		Host:   urlHost,
		Path:   joinPathRoot(opts.PathRoot, "/ws"),
	}).String()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Host = headerHost
	applyTunnelHeaders(req.Header, headerHost, TunnelModeWS)

	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     false,
		DisableCompression:    true,
		ResponseHeaderTimeout: 20 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		DialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
			return opts.DialContext(dialCtx, network, dialAddr)
		},
	}
	if scheme == "wss" {
		tr.TLSClientConfig = &tls.Config{
			ServerName: serverName,
			MinVersion: tls.VersionTLS12,
		}
	}
	client := &http.Client{Transport: tr}

	c, resp, err := websocket.Dial(ctx, req.URL.String(), &websocket.DialOptions{
		HTTPClient:      client,
		HTTPHeader:      req.Header,
		Host:            headerHost,
		CompressionMode: websocket.CompressionDisabled,
	})
	if resp != nil && resp.Body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4*1024))
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	return websocket.NetConn(context.Background(), c, websocket.MessageBinary), nil
}
