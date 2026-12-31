package pipeline

import (
	"bytes"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// proxy forwards TCP connections to RabbitMQ or Redis. A program that connects
// through it can lose the server while the containers keep running.
type proxy struct {
	server   string
	listener net.Listener

	mu    sync.Mutex
	down  bool
	conns []*proxied // in the order the program opened them
	// request is what the program has to send for asked to close.
	request []byte
	asked   chan struct{}
}

// proxied is one connection of a program and the one to the server behind it.
type proxied struct {
	program, server net.Conn

	mu    sync.Mutex
	muted bool
}

// proxy starts a proxy in front of the broker of the stack.
func (s *stack) proxy(t *testing.T) *proxy {
	t.Helper()
	return startProxy(t, net.JoinHostPort(s.env.RabbitMQHost, strconv.Itoa(s.env.RabbitMQPort)))
}

// redisProxy starts a proxy in front of the Redis of the stack.
func (s *stack) redisProxy(t *testing.T) *proxy {
	t.Helper()
	return startProxy(t, s.env.RedisAddr)
}

func startProxy(t *testing.T, server string) *proxy {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	p := &proxy{server: server, listener: listener}
	go p.accept()
	t.Cleanup(func() {
		listener.Close()
		p.setDown(true)
	})
	return p
}

// env returns the variables that lead a program to a proxy of RabbitMQ.
func (p *proxy) env() []string {
	addr := p.listener.Addr().(*net.TCPAddr)
	return []string{"RABBITMQ_HOST=" + addr.IP.String(), "RABBITMQ_PORT=" + strconv.Itoa(addr.Port)}
}

// redisEnv returns the variable that leads a program to a proxy of Redis.
func (p *proxy) redisEnv() []string { return []string{"REDIS_ADDR=" + p.listener.Addr().String()} }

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

// mute drops everything the server sends on the i-th connection from now on.
// What the program sends still reaches the server.
func (p *proxy) mute(t *testing.T, i int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Greater(t, len(p.conns), i, "connections through the proxy")
	p.conns[i].mute()
}

// muteAt mutes the connection on which the program sends text, before the
// server can answer. The returned channel is closed then.
func (p *proxy) muteAt(text string) <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.request, p.asked = []byte(text), make(chan struct{})
	return p.asked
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
	server, err := net.Dial("tcp", p.server)
	if err != nil {
		program.Close()
		return
	}
	c := &proxied{program: program, server: server}
	defer c.close()
	if !p.add(c) {
		return
	}
	go func() {
		defer c.close()
		_, _ = io.Copy(requests{p, c}, program)
	}()
	_, _ = io.Copy(c, server)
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

// requests passes on what the program sends.
type requests struct {
	proxy *proxy
	conn  *proxied
}

func (r requests) Write(b []byte) (int, error) {
	r.proxy.mu.Lock()
	if r.proxy.request != nil && bytes.Contains(b, r.proxy.request) {
		r.conn.mute()
		r.proxy.request = nil
		close(r.proxy.asked)
	}
	r.proxy.mu.Unlock()
	return r.conn.server.Write(b)
}

func (c *proxied) mute() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.muted = true
}

// Write passes on what the server has sent.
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
	c.server.Close()
}
