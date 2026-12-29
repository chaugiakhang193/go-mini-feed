package pipeline

import (
	"io"
	"net"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// proxy forwards TCP connections to RabbitMQ. A program that connects through
// it can lose the broker while the containers keep running.
type proxy struct {
	broker   string
	listener net.Listener

	mu    sync.Mutex
	down  bool
	conns []*proxied // in the order the program opened them
}

// proxied is one connection of a program and the one to the broker behind it.
type proxied struct {
	program, broker net.Conn

	mu    sync.Mutex
	muted bool
}

// proxy starts a proxy in front of the broker of the stack.
func (s *stack) proxy(t *testing.T) *proxy {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	p := &proxy{
		broker:   net.JoinHostPort(s.env.RabbitMQHost, strconv.Itoa(s.env.RabbitMQPort)),
		listener: listener,
	}
	go p.accept()
	t.Cleanup(func() {
		listener.Close()
		p.setDown(true)
	})
	return p
}

// env returns the variables that lead a program to the proxy.
func (p *proxy) env() []string {
	addr := p.listener.Addr().(*net.TCPAddr)
	return []string{"RABBITMQ_HOST=" + addr.IP.String(), "RABBITMQ_PORT=" + strconv.Itoa(addr.Port)}
}

// setDown closes every connection and turns new ones away until
// setDown(false).
func (p *proxy) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		for _, c := range p.conns {
			c.close()
		}
	}
}

// mute drops everything the broker sends on the i-th connection from now on.
// What the program sends still reaches the broker.
func (p *proxy) mute(t *testing.T, i int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Greater(t, len(p.conns), i, "connections through the proxy")
	c := p.conns[i]
	c.mu.Lock()
	defer c.mu.Unlock()
	c.muted = true
}

func (p *proxy) accept() {
	for {
		program, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.serve(program)
	}
}

// serve copies both directions until one side closes, and then closes both.
func (p *proxy) serve(program net.Conn) {
	broker, err := net.Dial("tcp", p.broker)
	if err != nil {
		program.Close()
		return
	}
	c := &proxied{program: program, broker: broker}
	defer c.close()
	if !p.add(c) {
		return
	}
	go func() {
		defer c.close()
		_, _ = io.Copy(broker, program)
	}()
	_, _ = io.Copy(c, broker)
}

// add returns false while the proxy is down.
func (p *proxy) add(c *proxied) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.down {
		return false
	}
	p.conns = append(p.conns, c)
	return true
}

// Write passes on what the broker has sent.
func (c *proxied) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.muted {
		return len(b), nil
	}
	return c.program.Write(b)
}

func (c *proxied) close() {
	c.program.Close()
	c.broker.Close()
}
