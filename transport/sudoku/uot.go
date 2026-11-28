package sudoku

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"sync"
	"time"
)

// UoT framing (upstream Sudoku "UoT"): each datagram frame is
//
//	u16 address length | u16 payload length | SOCKS5 address | payload
//
// The session is started with a KIP StartUoT control message, after which the
// stream carries these frames verbatim.
const (
	uotHeaderSize = 4
	// maxUoTAddrLen bounds an encoded SOCKS5 address: atyp + len + 255 + port.
	maxUoTAddrLen = 1 + 1 + 255 + 2
)

// WriteDatagram sends a single UDP datagram frame over a reliable stream.
func WriteDatagram(w io.Writer, addr string, payload []byte) error {
	addrBuf, err := EncodeAddress(addr)
	if err != nil {
		return fmt.Errorf("encode address: %w", err)
	}
	return writeDatagram(w, payload, addrBuf)
}

// writeDatagram sends the whole frame with one write, so it is sealed as one record.
func writeDatagram(w io.Writer, payload []byte, addrBuf []byte) error {
	if len(payload) > math.MaxUint16 {
		return fmt.Errorf("payload too large: %d", len(payload))
	}
	if len(addrBuf) == 0 || len(addrBuf) > math.MaxUint16 {
		return fmt.Errorf("address length invalid: %d", len(addrBuf))
	}

	frame := make([]byte, uotHeaderSize+len(addrBuf)+len(payload))
	binary.BigEndian.PutUint16(frame[:2], uint16(len(addrBuf)))
	binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
	copy(frame[uotHeaderSize:], addrBuf)
	copy(frame[uotHeaderSize+len(addrBuf):], payload)

	_, err := w.Write(frame)
	return err
}

// UoTReader reads datagram frames from a UoT stream. The header and address are read into
// scratch space owned by the reader, so a frame costs no allocation besides its address.
type UoTReader struct {
	r   io.Reader
	buf [uotHeaderSize + maxUoTAddrLen]byte
}

func NewUoTReader(r io.Reader) *UoTReader {
	return &UoTReader{r: r}
}

// readHeader reads the next frame's header and address and leaves its payload
// (payloadLen bytes) unread.
func (u *UoTReader) readHeader() (addr string, payloadLen int, err error) {
	if _, err = io.ReadFull(u.r, u.buf[:uotHeaderSize]); err != nil {
		return "", 0, err
	}
	addrLen := int(binary.BigEndian.Uint16(u.buf[:2]))
	payloadLen = int(binary.BigEndian.Uint16(u.buf[2:]))
	if addrLen == 0 {
		return "", 0, fmt.Errorf("invalid address length: %d", addrLen)
	}

	// An encoded address is at most maxUoTAddrLen bytes; anything after it is padding.
	n := addrLen
	if n > maxUoTAddrLen {
		n = maxUoTAddrLen
	}
	if _, err = io.ReadFull(u.r, u.buf[uotHeaderSize:uotHeaderSize+n]); err != nil {
		return "", 0, err
	}
	if err = discardBytes(u.r, addrLen-n); err != nil {
		return "", 0, err
	}
	addr, err = DecodeAddress(bytes.NewReader(u.buf[uotHeaderSize : uotHeaderSize+n]))
	if err != nil {
		return "", 0, fmt.Errorf("decode address: %w", err)
	}
	return addr, payloadLen, nil
}

// ReadDatagram reads the next frame.
func (u *UoTReader) ReadDatagram() (string, []byte, error) {
	addr, payloadLen, err := u.readHeader()
	if err != nil {
		return "", nil, err
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(u.r, payload); err != nil {
		return "", nil, err
	}
	return addr, payload, nil
}

// UoTPacketConn adapts a net.Conn with the Sudoku UoT framing to net.PacketConn.
type UoTPacketConn struct {
	conn    net.Conn
	reader  *UoTReader
	writeMu sync.Mutex
}

func NewUoTPacketConn(conn net.Conn) *UoTPacketConn {
	return &UoTPacketConn{conn: conn, reader: NewUoTReader(conn)}
}

func (c *UoTPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		addr, payloadLen, err := c.reader.readHeader()
		if err != nil {
			return 0, nil, err
		}

		udpAddr, addrErr := uotUDPAddr(addr)
		if payloadLen > len(p) {
			if discardErr := discardBytes(c.conn, payloadLen); discardErr != nil {
				return 0, nil, discardErr
			}
			return 0, nil, io.ErrShortBuffer
		}
		if addrErr != nil {
			if discardErr := discardBytes(c.conn, payloadLen); discardErr != nil {
				return 0, nil, discardErr
			}
			continue
		}
		if _, err := io.ReadFull(c.conn, p[:payloadLen]); err != nil {
			return 0, nil, err
		}
		return payloadLen, udpAddr, nil
	}
}

func (c *UoTPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if addr == nil {
		return 0, errors.New("address is nil")
	}
	addrBuf, err := EncodeAddress(addr.String())
	if err != nil {
		return 0, fmt.Errorf("encode address: %w", err)
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := writeDatagram(c.conn, p, addrBuf); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *UoTPacketConn) Close() error {
	return c.conn.Close()
}

func (c *UoTPacketConn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *UoTPacketConn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *UoTPacketConn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *UoTPacketConn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

func discardBytes(r io.Reader, n int) error {
	if n <= 0 {
		return nil
	}
	_, err := io.CopyN(io.Discard, r, int64(n))
	return err
}

// uotUDPAddr converts a datagram peer to a *net.UDPAddr without resolving
// names: only IP literals are accepted, matching upstream (a datagram whose
// address cannot be parsed is dropped instead of triggering a DNS lookup).
func uotUDPAddr(addr string) (*net.UDPAddr, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, err
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, fmt.Errorf("non-literal address: %q", host)
	}
	return &net.UDPAddr{IP: ip, Port: int(port)}, nil
}
