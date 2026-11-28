package sudoku

import (
	"bytes"
	"testing"
)

func TestAddressRoundTrip(t *testing.T) {
	cases := []string{
		"1.2.3.4:443",
		"[2001:db8::1]:8443",
		"example.com:80",
		// IPv4-mapped IPv6 must encode as IPv4, like upstream.
		"[::ffff:1.2.3.4]:53",
	}
	for _, raw := range cases {
		encoded, err := EncodeAddress(raw)
		if err != nil {
			t.Fatalf("EncodeAddress(%q): %v", raw, err)
		}
		decoded, err := DecodeAddress(bytes.NewReader(encoded))
		if err != nil {
			t.Fatalf("DecodeAddress(%q): %v", raw, err)
		}
		want := raw
		if raw == "[::ffff:1.2.3.4]:53" {
			want = "1.2.3.4:53"
		}
		if decoded != want {
			t.Fatalf("roundtrip: got %q want %q", decoded, want)
		}
	}
}

func TestAddressZoneDropped(t *testing.T) {
	encoded, err := EncodeAddress("[fe80::1%eth0]:53")
	if err != nil {
		t.Fatalf("EncodeAddress: %v", err)
	}
	if encoded[0] != 0x04 {
		t.Fatalf("expected an IPv6 encoding, got type %d", encoded[0])
	}
	decoded, err := DecodeAddress(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("DecodeAddress: %v", err)
	}
	if decoded != "[fe80::1]:53" {
		t.Fatalf("zone not dropped: %q", decoded)
	}
}
