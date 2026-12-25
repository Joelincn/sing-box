package sudoku

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/transport/sudoku/crypto"
	"github.com/sagernet/sing-box/transport/sudoku/obfs/httpmask"
	"github.com/sagernet/sing-box/transport/sudoku/obfs/sudoku"
)

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (bc *bufferedConn) Read(p []byte) (int, error) {
	return bc.r.Read(p)
}

type preBufferedConn struct {
	net.Conn
	buf []byte
}

func (p *preBufferedConn) Read(b []byte) (int, error) {
	if len(p.buf) > 0 {
		n := copy(b, p.buf)
		p.buf = p.buf[n:]
		return n, nil
	}
	if p.Conn == nil {
		return 0, io.EOF
	}
	return p.Conn.Read(b)
}

type directionalConn struct {
	net.Conn
	reader  io.Reader
	writer  io.Writer
	closers []func() error
}

func (c *directionalConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func (c *directionalConn) Write(p []byte) (int, error) {
	return c.writer.Write(p)
}

func (c *directionalConn) Close() error {
	var firstErr error
	for _, fn := range c.closers {
		if fn == nil {
			continue
		}
		if err := fn(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := c.Conn.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

const (
	downlinkModePure   byte = 0x01
	downlinkModePacked byte = 0x02
)

func downlinkMode(cfg *ProtocolConfig) byte {
	if cfg.EnablePureDownlink {
		return downlinkModePure
	}
	return downlinkModePacked
}

func oppositeDirectionTable(table *sudoku.Table) *sudoku.Table {
	if table == nil {
		return nil
	}
	if other := table.OppositeDirection(); other != nil {
		return other
	}
	return table
}

// newClientDownlinkReader mirrors upstream: the downlink always uses the
// opposite-direction table, either as a pure Sudoku stream or as the packed
// (bandwidth-optimized) framing.
func newClientDownlinkReader(raw net.Conn, table *sudoku.Table, paddingMin, paddingMax int, pureDownlink bool) io.Reader {
	downlinkTable := oppositeDirectionTable(table)
	if pureDownlink {
		if downlinkTable == table {
			return nil
		}
		return sudoku.NewConn(raw, downlinkTable, paddingMin, paddingMax, false)
	}
	return sudoku.NewPackedConn(raw, downlinkTable, paddingMin, paddingMax)
}

func buildClientObfsConn(raw net.Conn, cfg *ProtocolConfig, table *sudoku.Table) net.Conn {
	baseSudoku := sudoku.NewConn(raw, table, cfg.PaddingMin, cfg.PaddingMax, false)
	downlinkReader := newClientDownlinkReader(raw, table, cfg.PaddingMin, cfg.PaddingMax, cfg.EnablePureDownlink)
	if downlinkReader == nil {
		return baseSudoku
	}
	return &directionalConn{
		Conn:   raw,
		reader: downlinkReader,
		writer: baseSudoku,
	}
}

func buildServerObfsConn(raw net.Conn, cfg *ProtocolConfig, table *sudoku.Table, record bool) (*sudoku.Conn, net.Conn) {
	uplinkSudoku := sudoku.NewConn(raw, table, cfg.PaddingMin, cfg.PaddingMax, record)
	downlinkTable := oppositeDirectionTable(table)
	downlinkWriter, closers := sudoku.NewServerDownlinkWriter(raw, downlinkTable, cfg.PaddingMin, cfg.PaddingMax, cfg.EnablePureDownlink)
	return uplinkSudoku, &directionalConn{
		Conn:    raw,
		reader:  uplinkSudoku,
		writer:  downlinkWriter,
		closers: closers,
	}
}

type ClientHandshakeOptions struct {
	HTTPMaskStrategy string
}

func ClientHandshake(rawConn net.Conn, cfg *ProtocolConfig) (net.Conn, error) {
	return ClientHandshakeWithContext(context.Background(), rawConn, cfg, ClientHandshakeOptions{})
}

func isLegacyHTTPMaskMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "legacy":
		return true
	default:
		return false
	}
}

func ClientHandshakeWithOptions(rawConn net.Conn, cfg *ProtocolConfig, opt ClientHandshakeOptions) (net.Conn, error) {
	return ClientHandshakeWithContext(context.Background(), rawConn, cfg, opt)
}

func ClientHandshakeWithContext(ctx context.Context, rawConn net.Conn, cfg *ProtocolConfig, opt ClientHandshakeOptions) (net.Conn, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config is required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout := time.Duration(cfg.HandshakeTimeoutSeconds) * time.Second; timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	var (
		finishedAccess sync.Mutex
		finished       bool
		stopCancel     func() bool
	)
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			finishedAccess.Lock()
			if !finished {
				_ = rawConn.Close()
			}
			finishedAccess.Unlock()
		})
		defer func() {
			finishedAccess.Lock()
			finished = true
			finishedAccess.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
		}()
	}

	if !cfg.DisableHTTPMask && isLegacyHTTPMaskMode(cfg.HTTPMaskMode) {
		if err := httpmask.WriteRandomRequestHeaderWithPathRoot(rawConn, cfg.ServerAddress, cfg.HTTPMaskPathRoot); err != nil {
			return nil, fmt.Errorf("write http mask failed: %w", err)
		}
	}

	choice, err := pickClientTable(cfg)
	if err != nil {
		return nil, err
	}

	seed := ClientAEADSeed(cfg.Key)
	obfsConn := buildClientObfsConn(rawConn, cfg, choice.Table)
	pskC2S, pskS2C := derivePSKDirectionalBases(seed)
	rc, err := crypto.NewRecordConn(obfsConn, cfg.AEADMethod, pskC2S, pskS2C)
	if err != nil {
		return nil, fmt.Errorf("setup crypto failed: %w", err)
	}

	if _, err := kipHandshakeClient(rc, seed, kipUserHashFromKey(cfg.Key), KIPFeatAll, choice.Hint, choice.HasHint); err != nil {
		_ = rc.Close()
		return nil, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		_ = rc.Close()
		return nil, ctxErr
	}

	return rc, nil
}

func randomByte() byte {
	var b [1]byte
	if _, err := rand.Read(b[:]); err == nil {
		return b[0]
	}
	return byte(time.Now().UnixNano())
}
