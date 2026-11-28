package sudoku

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

// EncodeAddress encodes a "host:port" string into the SOCKS5 address format used by Sudoku.
func EncodeAddress(rawAddr string) ([]byte, error) {
	return AppendAddress(nil, rawAddr)
}

// AppendAddress appends the SOCKS5 encoding of rawAddr ("host:port") to dst; dst
// is returned unchanged on error. IPv4-mapped IPv6 literals are encoded as IPv4
// and IPv6 zones are dropped, matching upstream Sudoku.
func AppendAddress(dst []byte, rawAddr string) ([]byte, error) {
	host, portStr, err := net.SplitHostPort(rawAddr)
	if err != nil {
		return dst, err
	}

	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return dst, err
	}

	if i := strings.IndexByte(host, '%'); i >= 0 {
		// Zone identifiers are not representable in the SOCKS5 address encoding.
		host = host[:i]
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return AppendAddrPort(dst, netip.AddrPortFrom(ip, uint16(port))), nil
	}
	if len(host) > 255 {
		return dst, fmt.Errorf("domain too long")
	}

	dst = append(dst, 0x03, byte(len(host)))
	dst = append(dst, host...)
	return append(dst, byte(port>>8), byte(port)), nil
}

// AppendAddrPort appends the SOCKS5 encoding of an IP destination to dst.
// IPv4-mapped IPv6 addresses are encoded as IPv4 and zones are dropped.
func AppendAddrPort(dst []byte, ap netip.AddrPort) []byte {
	if ip := ap.Addr().Unmap(); ip.Is4() {
		v := ip.As4()
		dst = append(dst, 0x01)
		dst = append(dst, v[:]...)
	} else {
		v := ip.As16()
		dst = append(dst, 0x04)
		dst = append(dst, v[:]...)
	}
	return append(dst, byte(ap.Port()>>8), byte(ap.Port()))
}

// DecodeAddress decodes a SOCKS5 address from the given reader and returns it as "host:port".
func DecodeAddress(r io.Reader) (string, error) {
	var atyp [1]byte
	if _, err := io.ReadFull(r, atyp[:]); err != nil {
		return "", err
	}

	switch atyp[0] {
	case 0x01: // IPv4
		var ipBuf [net.IPv4len]byte
		if _, err := io.ReadFull(r, ipBuf[:]); err != nil {
			return "", err
		}
		var portBuf [2]byte
		if _, err := io.ReadFull(r, portBuf[:]); err != nil {
			return "", err
		}
		return net.JoinHostPort(net.IP(ipBuf[:]).String(), strconv.Itoa(int(binary.BigEndian.Uint16(portBuf[:])))), nil
	case 0x04: // IPv6
		var ipBuf [net.IPv6len]byte
		if _, err := io.ReadFull(r, ipBuf[:]); err != nil {
			return "", err
		}
		var portBuf [2]byte
		if _, err := io.ReadFull(r, portBuf[:]); err != nil {
			return "", err
		}
		return net.JoinHostPort(net.IP(ipBuf[:]).String(), strconv.Itoa(int(binary.BigEndian.Uint16(portBuf[:])))), nil
	case 0x03: // domain
		var lengthBuf [1]byte
		if _, err := io.ReadFull(r, lengthBuf[:]); err != nil {
			return "", err
		}
		hostBuf := make([]byte, int(lengthBuf[0]))
		if _, err := io.ReadFull(r, hostBuf); err != nil {
			return "", err
		}
		var portBuf [2]byte
		if _, err := io.ReadFull(r, portBuf[:]); err != nil {
			return "", err
		}
		return net.JoinHostPort(string(hostBuf), strconv.Itoa(int(binary.BigEndian.Uint16(portBuf[:])))), nil
	default:
		return "", fmt.Errorf("unknown address type: %d", atyp[0])
	}
}
