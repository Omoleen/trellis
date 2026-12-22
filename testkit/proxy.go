package testkit

import (
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
)

// Proxy is a TCP proxy between the code under test and a server (usually
// Postgres) that fails on demand: the network faults of BASE §11.7a.
type Proxy struct {
	ln       net.Listener
	upstream string

	mu    sync.Mutex
	mode  proxyMode
	conns map[net.Conn]struct{}
}

type proxyMode int

const (
	forward   proxyMode = iota
	refuse              // new connections are closed at once
	blackhole           // new connections are accepted and never answered
)

// NewProxy listens on a free local port and forwards to upstream (host:port).
func NewProxy(t testing.TB, upstream string) *Proxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{ln: ln, upstream: upstream, conns: map[net.Conn]struct{}{}}
	go p.accept()
	t.Cleanup(func() {
		_ = ln.Close()
		p.Cut()
	})
	return p
}

// Addr is the proxy's host:port.
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Via returns rawURL with its host replaced by the proxy's.
func (p *Proxy) Via(t testing.TB, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = p.Addr()
	return u.String()
}

// Cut closes every open connection, as a network failure or a database
// restart would. New connections still work.
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		_ = c.Close()
	}
	clear(p.conns)
}

// Refuse cuts every connection and closes new ones at once (server down).
func (p *Proxy) Refuse() { p.set(refuse); p.Cut() }

// Blackhole cuts every connection and leaves new ones unanswered (a
// partition: packets dropped, nothing refused).
func (p *Proxy) Blackhole() { p.set(blackhole); p.Cut() }

// Restore forwards new connections again.
func (p *Proxy) Restore() { p.set(forward) }

func (p *Proxy) set(m proxyMode) {
	p.mu.Lock()
	p.mode = m
	p.mu.Unlock()
}

func (p *Proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return // closed
		}
		p.mu.Lock()
		mode := p.mode
		p.conns[c] = struct{}{}
		p.mu.Unlock()
		switch mode {
		case refuse:
			p.drop(c)
		case blackhole: // held open, unanswered, until Cut or Restore+Cut
		case forward:
			go p.pipe(c)
		}
	}
}

func (p *Proxy) pipe(client net.Conn) {
	server, err := (&net.Dialer{}).Dial("tcp", p.upstream)
	if err != nil {
		p.drop(client)
		return
	}
	p.mu.Lock()
	if _, open := p.conns[client]; !open {
		p.mu.Unlock()
		_ = server.Close()
		return
	}
	p.conns[server] = struct{}{}
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	cp := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src) // ends when either side closes
		done <- struct{}{}
	}
	go cp(server, client)
	go cp(client, server)
	<-done
	p.drop(client)
	p.drop(server)
}

func (p *Proxy) drop(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}
