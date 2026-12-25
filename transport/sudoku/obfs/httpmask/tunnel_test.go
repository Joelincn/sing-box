package httpmask

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDialTunnelAutoFallbackSurvivesAndUsesPathRoot(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	paths := make(chan string, 8)
	received := make(chan []byte, 1)
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				for {
					request, readErr := http.ReadRequest(reader)
					if readErr != nil {
						return
					}
					paths <- request.URL.Path
					if strings.HasSuffix(request.URL.Path, "/session") {
						_, _ = io.WriteString(conn, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
					buffer := make([]byte, 32)
					n, bodyErr := request.Body.Read(buffer)
					if bodyErr == nil && n > 0 {
						received <- append([]byte(nil), buffer[:n]...)
					} else {
						received <- nil
					}
				}
			}(conn)
		}
	}()
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := DialTunnel(ctx, listener.Addr().String(), TunnelDialOptions{
		Mode:        "auto",
		PathRoot:    "root",
		DialContext: dial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write([]byte("hello"))
		writeDone <- err
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("write after auto tunnel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("write after auto tunnel timed out")
	}
	select {
	case data := <-received:
		if string(data) != "hello" {
			t.Fatalf("server received %q, want hello", data)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive tunneled data")
	}
	for {
		select {
		case path := <-paths:
			if !strings.HasPrefix(path, "/root/") {
				t.Fatalf("request path %q does not use path_root", path)
			}
		default:
			return
		}
	}
}
