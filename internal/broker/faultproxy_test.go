//go:build integration

package broker

import (
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
)

// faultProxy sits between a client and RabbitMQ to inject network faults:
//
//   - Sever closes every open connection, like a dropped network or a
//     crashed broker. New connections are still accepted.
//   - Freeze stops forwarding bytes without closing anything, like a hung
//     network: the client keeps a live-looking connection that never
//     answers. Thaw resumes forwarding.
type faultProxy struct {
	t      *testing.T
	ln     net.Listener
	target string

	gate   sync.RWMutex // write-locked while frozen; forwarders read-lock per write
	mu     sync.Mutex
	frozen bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newFaultProxy(t *testing.T, target string) *faultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &faultProxy{t: t, ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	p.wg.Go(p.acceptLoop)
	t.Cleanup(func() {
		p.Thaw()
		ln.Close()
		p.Sever()
		p.wg.Wait()
	})
	return p
}

// proxiedURL rewrites an AMQP URL to go through the proxy.
func (p *faultProxy) proxiedURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		p.t.Fatal(err)
	}
	u.Host = p.ln.Addr().String()
	return u.String()
}

func (p *faultProxy) acceptLoop() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return // listener closed
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			client.Close()
			continue
		}
		p.track(client, server)
		p.wg.Go(func() { p.forward(server, client) })
		p.wg.Go(func() { p.forward(client, server) })
	}
}

func (p *faultProxy) forward(dst, src net.Conn) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.gate.RLock() // blocks while frozen
			_, werr := dst.Write(buf[:n])
			p.gate.RUnlock()
			if werr != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				p.t.Logf("fault proxy: %v", err)
			}
			return
		}
	}
}

func (p *faultProxy) track(conns ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range conns {
		p.conns[c] = struct{}{}
	}
}

// Sever closes every open connection through the proxy.
func (p *faultProxy) Sever() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
		delete(p.conns, c)
	}
}

// Freeze stops forwarding bytes in both directions.
func (p *faultProxy) Freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.frozen {
		p.gate.Lock()
		p.frozen = true
	}
}

// Thaw resumes forwarding.
func (p *faultProxy) Thaw() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.frozen {
		p.gate.Unlock()
		p.frozen = false
	}
}
