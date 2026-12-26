package rmqlab

import (
	"io"
	"net"
	"sync"
)

// Proxy forwards TCP connections from a port on 127.0.0.1 to the broker. A
// lab that dials through it can take the broker away without stopping the
// container, and can count the connections its clients hold open.
type Proxy struct {
	target   string
	listener net.Listener

	mu    sync.Mutex
	down  bool
	conns map[net.Conn]net.Conn // client side to broker side
}

// NewProxy starts a proxy in front of target, a host:port.
func NewProxy(target string) (*Proxy, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{target: target, listener: listener, conns: make(map[net.Conn]net.Conn)}
	go p.accept()
	return p, nil
}

// Addr returns the host:port to dial.
func (p *Proxy) Addr() string {
	return p.listener.Addr().String()
}

// SetDown closes every connection and turns new ones away until SetDown(false).
func (p *Proxy) SetDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		p.closeAll()
	}
}

// Open returns the number of connections that neither side has closed.
func (p *Proxy) Open() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// Close stops the proxy and closes every connection.
func (p *Proxy) Close() error {
	p.SetDown(true)
	return p.listener.Close()
}

func (p *Proxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.serve(client)
	}
}

// serve copies both directions until one side closes, and then closes both.
func (p *Proxy) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	if !p.add(client, server) {
		return
	}
	defer p.remove(client)

	done := make(chan struct{}, 2)
	forward := func(dst, src net.Conn) {
		io.Copy(dst, src)
		done <- struct{}{}
	}
	go forward(server, client)
	go forward(client, server)
	<-done
}

// add registers a connection. It returns false while the proxy is down.
func (p *Proxy) add(client, server net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		return false
	}
	p.conns[client] = server
	return true
}

func (p *Proxy) remove(client net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, client)
}

// closeAll expects p.mu to be held.
func (p *Proxy) closeAll() {
	for client, server := range p.conns {
		client.Close()
		server.Close()
	}
}
