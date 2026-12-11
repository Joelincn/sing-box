package dialer

import (
	"context"
	"net"
	"net/netip"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const defaultCandidateFallbackDelay = 300 * time.Millisecond

type candidateDialResult struct {
	conn    net.Conn
	address netip.Addr
	err     error
}

// dialCandidateRace dials the candidates with a staggered start: the first
// address is dialed immediately, every following one is started after an
// additional fallback delay. The first successful connection wins, all
// remaining attempts are cancelled and their connections closed.
func dialCandidateRace(
	ctx context.Context,
	dialer N.Dialer,
	network string,
	destination M.Socksaddr,
	addresses []netip.Addr,
	fallbackDelay time.Duration,
	onSuccess func(address netip.Addr),
	onFailure func(address netip.Addr),
) (net.Conn, error) {
	if len(addresses) == 0 {
		return nil, E.New("missing dial candidates")
	}
	if len(addresses) == 1 {
		return dialer.DialContext(ctx, network, M.SocksaddrFrom(addresses[0], destination.Port))
	}
	if fallbackDelay <= 0 {
		fallbackDelay = defaultCandidateFallbackDelay
	}
	raceCtx, cancel := context.WithCancel(ctx)
	results := make(chan candidateDialResult, len(addresses))
	for index, address := range addresses {
		go func(index int, address netip.Addr) {
			if index > 0 {
				timer := time.NewTimer(time.Duration(index) * fallbackDelay)
				defer timer.Stop()
				select {
				case <-raceCtx.Done():
					results <- candidateDialResult{address: address, err: raceCtx.Err()}
					return
				case <-timer.C:
				}
			}
			conn, err := dialer.DialContext(raceCtx, network, M.SocksaddrFrom(address, destination.Port))
			results <- candidateDialResult{conn: conn, address: address, err: err}
		}(index, address)
	}
	var (
		received int
		dialErrs []error
	)
	for received < len(addresses) {
		select {
		case <-ctx.Done():
			cancel()
			go closeCandidateResults(results, len(addresses)-received)
			return nil, ctx.Err()
		case result := <-results:
			received++
			if result.err == nil {
				cancel()
				if onSuccess != nil {
					onSuccess(result.address)
				}
				if remaining := len(addresses) - received; remaining > 0 {
					go closeCandidateResults(results, remaining)
				}
				return result.conn, nil
			}
			if onFailure != nil {
				onFailure(result.address)
			}
			dialErrs = append(dialErrs, result.err)
		}
	}
	cancel()
	return nil, E.Errors(dialErrs...)
}

func closeCandidateResults(results <-chan candidateDialResult, count int) {
	for i := 0; i < count; i++ {
		result := <-results
		if result.conn != nil {
			result.conn.Close()
		}
	}
}
