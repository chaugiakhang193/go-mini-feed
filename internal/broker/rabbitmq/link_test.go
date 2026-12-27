package rabbitmq

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowConn is an AMQP connection whose Close takes a while and returns err.
type slowConn struct {
	takes time.Duration
	err   error
}

func (c slowConn) Close() error {
	time.Sleep(c.takes)
	return c.err
}

// A call has returned and its context ends later. The connection stays open
// for the calls that follow.
func TestWatchEndsWithStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := &fakeRawConn{}
		l := &link{raw: raw}
		ctx, cancel := context.WithCancel(context.Background())

		l.watch(ctx)()
		cancel()
		synctest.Wait()

		assert.Zero(t, raw.closes.Load())
	})
}

// The race detector reports an abort that reads the connection without the
// lock.
func TestAbortDuringTheConnect(t *testing.T) {
	l := &link{}
	aborted := make(chan struct{})
	netDial := func(string, string) (net.Conn, error) {
		go func() {
			defer close(aborted)
			l.abort()
		}()
		return &fakeRawConn{}, nil
	}

	_, err := l.track(context.Background(), netDial)("tcp", "192.0.2.1:5673")

	require.NoError(t, err)
	<-aborted
}

// The next connection is open when the time limit of the first close would
// have passed.
func TestCloseConnLeavesTheNextConnectionAlone(t *testing.T) {
	for name, closeErr := range map[string]error{"confirmed": nil, "already_closed": amqp.ErrClosed} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &link{raw: &fakeRawConn{}}
				require.NoError(t, l.closeConn(slowConn{err: closeErr}))
				next := &fakeRawConn{}
				l.raw = next

				time.Sleep(2 * closeTimeout)

				assert.Zero(t, next.closes.Load())
			})
		})
	}
}

// The AMQP close returns while the abort is still closing the TCP connection.
func TestCloseConnWaitsForTheAbort(t *testing.T) {
	for name, closeErr := range map[string]error{
		"without_an_answer":     errors.New("connection cut"),
		"answered_at_the_limit": nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				raw := &fakeRawConn{delay: 100 * time.Millisecond}
				l := &link{raw: raw}

				err := l.closeConn(slowConn{takes: closeTimeout + 10*time.Millisecond, err: closeErr})

				assert.Equal(t, int32(1), raw.closes.Load(), "closeConn returned before the abort")
				assert.ErrorIs(t, err, closeErr)
			})
		})
	}
}

// The broker accepts the connection, sends nothing and reads nothing. The
// deadline of the handshake ends a read and a write that does not fit into the
// buffers.
func TestDialWithinBoundsTheHandshake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	calls := map[string]func(net.Conn) error{
		"read": func(conn net.Conn) error {
			_, err := conn.Read(make([]byte, 1))
			return err
		},
		"write": func(conn net.Conn) error {
			_, err := conn.Write(make([]byte, 64<<20))
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			conn, err := dialWithin(context.Background(), "tcp", ln.Addr().String(), 100*time.Millisecond)
			require.NoError(t, err)
			defer conn.Close()
			unblock := time.AfterFunc(5*time.Second, func() { conn.Close() })
			defer unblock.Stop()

			assert.ErrorIs(t, call(conn), os.ErrDeadlineExceeded)
		})
	}
}

// The context ends while the new connection waits for the lock of an abort.
func TestCancelBeforeTheConnectionIsRemembered(t *testing.T) {
	raw := &fakeRawConn{}
	l := &link{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opened := make(chan struct{})
	done := make(chan error, 1)
	l.mu.Lock()
	go func() {
		_, err := l.track(ctx, func(string, string) (net.Conn, error) {
			close(opened)
			return raw, nil
		})("tcp", "192.0.2.1:5673")
		done <- err
	}()
	<-opened
	time.Sleep(20 * time.Millisecond)
	cancel()
	l.mu.Unlock()

	assert.ErrorIs(t, <-done, context.Canceled)
	assert.Equal(t, int32(1), raw.closes.Load())
}
