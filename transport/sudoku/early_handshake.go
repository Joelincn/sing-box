package sudoku

import (
	"bytes"
	"crypto/ecdh"
	"crypto/rand"
	"fmt"
	"net"
	"time"

	"github.com/sagernet/sing-box/transport/sudoku/crypto"
	httpmaskobfs "github.com/sagernet/sing-box/transport/sudoku/obfs/httpmask"
	sudokuobfs "github.com/sagernet/sing-box/transport/sudoku/obfs/sudoku"
)

// EarlyCodecConfig describes the codec parameters needed to build the
// throwaway connections used by the early handshake.
type EarlyCodecConfig struct {
	PSK                string
	AEAD               string
	EnablePureDownlink bool
	PaddingMin         int
	PaddingMax         int
}

// EarlyClientState holds the client half of an early handshake: the ClientHello
// that travels inside the tunnel upgrade request, plus the ephemeral key that
// turns the server's reply into session keys.
type EarlyClientState struct {
	RequestPayload []byte

	cfg         EarlyCodecConfig
	table       *sudokuobfs.Table
	nonce       [kipHelloNonceSize]byte
	ephemeral   *ecdh.PrivateKey
	sessionC2S  []byte
	sessionS2C  []byte
	responseSet bool
}

// earlyMemoryConn is a net.Conn backed by memory, used to encode/decode the
// handshake payloads without touching the network.
type earlyMemoryConn struct {
	reader *bytes.Reader
	write  bytes.Buffer
}

func newEarlyMemoryConn(readBuf []byte) *earlyMemoryConn {
	return &earlyMemoryConn{reader: bytes.NewReader(readBuf)}
}

func (c *earlyMemoryConn) Read(p []byte) (int, error) {
	if c == nil || c.reader == nil {
		return 0, net.ErrClosed
	}
	return c.reader.Read(p)
}

func (c *earlyMemoryConn) Write(p []byte) (int, error) {
	if c == nil {
		return 0, net.ErrClosed
	}
	return c.write.Write(p)
}

func (c *earlyMemoryConn) Close() error                     { return nil }
func (c *earlyMemoryConn) LocalAddr() net.Addr              { return earlyDummyAddr("local") }
func (c *earlyMemoryConn) RemoteAddr() net.Addr             { return earlyDummyAddr("remote") }
func (c *earlyMemoryConn) SetDeadline(time.Time) error      { return nil }
func (c *earlyMemoryConn) SetReadDeadline(time.Time) error  { return nil }
func (c *earlyMemoryConn) SetWriteDeadline(time.Time) error { return nil }
func (c *earlyMemoryConn) Written() []byte                  { return append([]byte(nil), c.write.Bytes()...) }

type earlyDummyAddr string

func (a earlyDummyAddr) Network() string { return string(a) }
func (a earlyDummyAddr) String() string  { return string(a) }

func buildEarlyClientObfsConn(raw net.Conn, cfg EarlyCodecConfig, table *sudokuobfs.Table) net.Conn {
	base := sudokuobfs.NewConn(raw, table, cfg.PaddingMin, cfg.PaddingMax, false)
	downlinkReader := newClientDownlinkReader(raw, table, cfg.PaddingMin, cfg.PaddingMax, cfg.EnablePureDownlink)
	if downlinkReader == nil {
		return base
	}
	return &directionalConn{
		Conn:   raw,
		reader: downlinkReader,
		writer: base,
	}
}

// NewEarlyClientState builds the ClientHello payload that the caller embeds in
// the tunnel upgrade request.
func NewEarlyClientState(cfg EarlyCodecConfig, table *sudokuobfs.Table, tableHint uint32, hasTableHint bool, userHash [kipHelloUserHashSize]byte, feats uint32) (*EarlyClientState, error) {
	if table == nil {
		return nil, fmt.Errorf("nil table")
	}

	curve := ecdh.X25519()
	ephemeral, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("ecdh generate failed: %w", err)
	}

	var nonce [kipHelloNonceSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, fmt.Errorf("nonce generate failed: %w", err)
	}

	var clientPub [kipHelloPubSize]byte
	copy(clientPub[:], ephemeral.PublicKey().Bytes())
	hello := newKIPClientHello(userHash, nonce, clientPub, feats, tableHint, hasTableHint)

	mem := newEarlyMemoryConn(nil)
	obfsConn := buildEarlyClientObfsConn(mem, cfg, table)
	pskC2S, pskS2C := derivePSKDirectionalBases(cfg.PSK)
	rc, err := crypto.NewRecordConn(obfsConn, cfg.AEAD, pskC2S, pskS2C)
	if err != nil {
		return nil, fmt.Errorf("client early crypto setup failed: %w", err)
	}
	if err := WriteKIPMessage(rc, KIPTypeClientHello, hello.EncodePayload()); err != nil {
		return nil, fmt.Errorf("write early client hello failed: %w", err)
	}

	return &EarlyClientState{
		RequestPayload: mem.Written(),
		cfg:            cfg,
		table:          table,
		nonce:          nonce,
		ephemeral:      ephemeral,
	}, nil
}

// ProcessResponse decodes the server's early ServerHello and derives the
// session keys.
func (s *EarlyClientState) ProcessResponse(payload []byte) error {
	if s == nil {
		return fmt.Errorf("nil client state")
	}

	mem := newEarlyMemoryConn(payload)
	obfsConn := buildEarlyClientObfsConn(mem, s.cfg, s.table)
	pskC2S, pskS2C := derivePSKDirectionalBases(s.cfg.PSK)
	rc, err := crypto.NewRecordConn(obfsConn, s.cfg.AEAD, pskC2S, pskS2C)
	if err != nil {
		return fmt.Errorf("client early crypto setup failed: %w", err)
	}

	msg, err := ReadKIPMessage(rc)
	if err != nil {
		return fmt.Errorf("read early server hello failed: %w", err)
	}
	if msg.Type != KIPTypeServerHello {
		return fmt.Errorf("unexpected early handshake message: %d", msg.Type)
	}
	sh, err := DecodeKIPServerHelloPayload(msg.Payload)
	if err != nil {
		return fmt.Errorf("decode early server hello failed: %w", err)
	}
	if sh.Nonce != s.nonce {
		return fmt.Errorf("early handshake nonce mismatch")
	}

	shared, err := x25519SharedSecret(s.ephemeral, sh.ServerPub[:])
	if err != nil {
		return fmt.Errorf("ecdh failed: %w", err)
	}
	s.sessionC2S, s.sessionS2C, err = deriveSessionDirectionalBases(s.cfg.PSK, shared, s.nonce)
	if err != nil {
		return fmt.Errorf("derive session keys failed: %w", err)
	}
	s.responseSet = true
	return nil
}

// WrapConn returns the session conn for an established tunnel.
func (s *EarlyClientState) WrapConn(raw net.Conn) (net.Conn, error) {
	if s == nil {
		return nil, fmt.Errorf("nil client state")
	}
	if !s.responseSet {
		return nil, fmt.Errorf("early handshake not completed")
	}

	obfsConn := buildEarlyClientObfsConn(raw, s.cfg, s.table)
	rc, err := crypto.NewRecordConn(obfsConn, s.cfg.AEAD, s.sessionC2S, s.sessionS2C)
	if err != nil {
		return nil, fmt.Errorf("setup client session crypto failed: %w", err)
	}
	return rc, nil
}

func (s *EarlyClientState) Ready() bool {
	return s != nil && s.responseSet
}

// NewHTTPMaskClientEarlyHandshake adapts the state to the httpmask dialer.
func NewHTTPMaskClientEarlyHandshake(cfg EarlyCodecConfig, table *sudokuobfs.Table, tableHint uint32, hasTableHint bool, userHash [kipHelloUserHashSize]byte, feats uint32) (*httpmaskobfs.ClientEarlyHandshake, error) {
	state, err := NewEarlyClientState(cfg, table, tableHint, hasTableHint, userHash, feats)
	if err != nil {
		return nil, err
	}
	return &httpmaskobfs.ClientEarlyHandshake{
		RequestPayload: state.RequestPayload,
		HandleResponse: state.ProcessResponse,
		Ready:          state.Ready,
		WrapConn:       state.WrapConn,
	}, nil
}
