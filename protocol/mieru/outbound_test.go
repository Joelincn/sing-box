package mieru

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"

	mieruclient "github.com/enfein/mieru/v3/apis/client"
)

type staticMieruResolver struct{}

func (staticMieruResolver) LookupIP(context.Context, string, string) ([]net.IP, error) {
	return []net.IP{net.ParseIP("192.0.2.10")}, nil
}

func TestBuildMieruClientConfigKeepsUDPResolver(t *testing.T) {
	options := option.MieruOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "example.com", ServerPort: 443},
		Transport:     "UDP",
		UserName:      "user",
		Password:      "pass",
	}
	resolver := staticMieruResolver{}
	config, err := buildMieruClientConfig(options, mieruDialer{}, resolver)
	if err != nil {
		t.Fatal(err)
	}
	if config.Resolver == nil {
		t.Fatal("client config must retain the resolver for UDP domain endpoints")
	}
	ips, err := config.Resolver.LookupIP(context.Background(), "ip4", "example.com")
	if err != nil || len(ips) != 1 || ips[0].String() != "192.0.2.10" {
		t.Fatalf("resolver lookup = %v, err = %v", ips, err)
	}
}

type fakeMieruClient struct {
	started int
	stopped int
	running bool
}

func (c *fakeMieruClient) Load() (*mieruclient.ClientConfig, error) {
	return nil, errors.New("not implemented")
}

func (c *fakeMieruClient) Store(*mieruclient.ClientConfig) error {
	return nil
}

func (c *fakeMieruClient) Start() error {
	c.started++
	c.running = true
	return nil
}

func (c *fakeMieruClient) Stop() error {
	c.stopped++
	c.running = false
	return nil
}

func (c *fakeMieruClient) IsRunning() bool {
	return c.running
}

func (c *fakeMieruClient) DialContext(context.Context, net.Addr) (net.Conn, error) {
	return nil, errors.New("not implemented")
}

func TestMieruLifecycleStartsAndStopsOnce(t *testing.T) {
	client := &fakeMieruClient{}
	outbound := &Outbound{
		ctx:    context.Background(),
		logger: log.NewNOPFactory().Logger(),
		client: client,
	}
	scope := adapter.NewScope(context.Background(), log.NewNOPFactory().Logger())
	if err := outbound.Start(adapter.StartStateInitialize, scope); err != nil {
		t.Fatal(err)
	}
	if client.started != 0 {
		t.Fatal("client should not start during Initialize")
	}
	if err := outbound.Start(adapter.StartStateStart, scope); err != nil {
		t.Fatal(err)
	}
	if client.started != 1 {
		t.Fatalf("start calls = %d, want 1", client.started)
	}
	if err := scope.Close(); err != nil {
		t.Fatal(err)
	}
	if client.stopped != 1 {
		t.Fatalf("stop calls = %d, want 1", client.stopped)
	}
	if err := outbound.Close(); err != nil {
		t.Fatal(err)
	}
	if client.stopped != 1 {
		t.Fatalf("repeated close should call Stop once, got %d", client.stopped)
	}
}
