package rmqlab

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// echoServer sends every byte back and returns its address.
func echoServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				io.Copy(conn, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

func newTestProxy(t *testing.T) *Proxy {
	t.Helper()
	p, err := NewProxy(echoServer(t))
	require.NoError(t, err)
	t.Cleanup(func() { p.Close() })
	return p
}

func dialProxy(t *testing.T, p *Proxy) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp4", p.Addr())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	return conn
}

// echo sends one byte and reads it back.
func echo(conn net.Conn) error {
	if _, err := conn.Write([]byte("x")); err != nil {
		return err
	}
	_, err := io.ReadFull(conn, make([]byte, 1))
	return err
}

func waitOpen(t *testing.T, p *Proxy, want int) {
	t.Helper()
	require.Eventually(t, func() bool { return p.Open() == want }, 2*time.Second, 5*time.Millisecond)
}

func TestProxyForwardsAndCountsConnections(t *testing.T) {
	p := newTestProxy(t)
	first, second := dialProxy(t, p), dialProxy(t, p)
	require.NoError(t, echo(first))
	require.NoError(t, echo(second))
	assert.Equal(t, 2, p.Open())

	first.Close()

	waitOpen(t, p, 1)
	assert.NoError(t, echo(second))
}

func TestProxyDownCutsAndTurnsAway(t *testing.T) {
	p := newTestProxy(t)
	before := dialProxy(t, p)
	require.NoError(t, echo(before))

	p.SetDown(true)

	assert.Error(t, echo(before))
	waitOpen(t, p, 0)
	assert.Error(t, echo(dialProxy(t, p)))

	p.SetDown(false)

	assert.NoError(t, echo(dialProxy(t, p)))
}
