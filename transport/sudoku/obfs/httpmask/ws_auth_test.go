package httpmask

import (
	"encoding/base64"
	"testing"
	"time"
)

// The ws tunnel auth token is a wire contract: client and server must derive
// the same value from the same key, mode, method and path. These tests pin the
// parts that must not drift.
func TestTunnelAuthTokenVerifies(t *testing.T) {
	const key = "7EAm3p41jiLVHyzrdJCnL_Do5uA-3iBZBFLdsQE0O2o"
	auth := newTunnelAuth(key, 0)
	if auth == nil {
		t.Fatal("newTunnelAuth returned nil for a non-empty key")
	}

	now := time.Now()
	token := auth.token(TunnelModeWS, "GET", "/ws", now)
	if token == "" {
		t.Fatal("empty token")
	}

	// The server accepts the token either bare (query param) or as a bearer value.
	if !auth.verifyValue(token, TunnelModeWS, "GET", "/ws", now) {
		t.Fatal("verifyValue rejected the token it just produced")
	}
	if !auth.verifyValue("Bearer "+token, TunnelModeWS, "GET", "/ws", now) {
		t.Fatal("verifyValue rejected the bearer form")
	}

	// Different mode/method/path must not validate.
	if auth.verifyValue(token, TunnelModeStream, "GET", "/ws", now) {
		t.Fatal("token accepted for a different tunnel mode")
	}
	if auth.verifyValue(token, TunnelModeWS, "POST", "/ws", now) {
		t.Fatal("token accepted for a different method")
	}
	if auth.verifyValue(token, TunnelModeWS, "GET", "/other", now) {
		t.Fatal("token accepted for a different path")
	}

	// A different key must not validate.
	other := newTunnelAuth("different-key", 0)
	if other.verifyValue(token, TunnelModeWS, "GET", "/ws", now) {
		t.Fatal("token accepted by a different key")
	}

	// Tokens outside the skew window must not validate.
	if auth.verifyValue(token, TunnelModeWS, "GET", "/ws", now.Add(10*time.Minute)) {
		t.Fatal("expired token accepted")
	}
}

func TestTunnelAuthEmptyKeyDisables(t *testing.T) {
	if auth := newTunnelAuth("", 0); auth != nil {
		t.Fatal("expected nil auth for an empty key")
	}
	// With auth disabled, verification must accept anything (no header).
	var nilAuth *tunnelAuth
	if !nilAuth.verifyValue("", TunnelModeWS, "GET", "/ws", time.Now()) {
		t.Fatal("nil auth should accept")
	}
}

func TestEarlyDataQueryRoundTrip(t *testing.T) {
	payload := []byte{0x6b, 0x69, 0x70, 0x01, 0x00, 0x00}
	raw := "ws://example.com:443/root/ws"
	withData, err := setEarlyDataQuery(raw, payload)
	if err != nil {
		t.Fatalf("setEarlyDataQuery: %v", err)
	}
	if withData == raw {
		t.Fatal("expected the ed query parameter to be added")
	}

	decoded, err := decodeEarlyDataHeader(base64.RawURLEncoding.EncodeToString(payload))
	if err != nil {
		t.Fatalf("decodeEarlyDataHeader: %v", err)
	}
	if string(decoded) != string(payload) {
		t.Fatalf("payload mismatch: %x", decoded)
	}

	// An empty payload must leave the URL untouched.
	if out, err := setEarlyDataQuery(raw, nil); err != nil || out != raw {
		t.Fatalf("empty payload changed the URL: %q (%v)", out, err)
	}
}
