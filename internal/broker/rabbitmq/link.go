package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// dialTimeout bounds the TCP connect and, with a deadline on the socket, the
// AMQP handshake. The library clears the deadline once the handshake is done.
// It is the timeout the library applies when it opens the connection itself.
const dialTimeout = 30 * time.Second

// closeTimeout bounds the wait for the broker to confirm a close. A broker
// that has not answered connection.close by then has its TCP connection
// closed.
const closeTimeout = 2 * time.Second

// link is the TCP connection under an AMQP connection. The AMQP library takes
// no context. Closing the TCP connection is the way to end a call that waits
// for the broker.
//
// The goroutine of context.AfterFunc runs abort while the owner of the link
// may be opening the next connection, and mu orders the two.
type link struct {
	mu sync.Mutex
	// raw is the latest TCP connection. abort closes it.
	raw net.Conn
}

// track returns netDial wrapped so that the connection it opens is the one
// abort closes. When ctx ends during the connect, abort runs while raw is
// still the previous connection. The new one is checked against ctx under
// the lock and closed when ctx has ended.
func (l *link) track(ctx context.Context, netDial func(network, addr string) (net.Conn, error)) func(network, addr string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		conn, err := dialTCP(ctx, network, addr, netDial)
		if err != nil {
			return nil, err
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if err := ctx.Err(); err != nil {
			conn.Close()
			return nil, err
		}
		l.raw = conn
		return conn, nil
	}
}

// dialTCP opens the TCP connection. A nil netDial opens it the way the
// library does on its own, with dialTimeout as the bound of the connect and
// of the handshake. Unlike the library, the connect follows ctx.
func dialTCP(ctx context.Context, network, addr string, netDial func(network, addr string) (net.Conn, error)) (net.Conn, error) {
	if netDial != nil {
		return netDial(network, addr)
	}
	return dialWithin(ctx, network, addr, dialTimeout)
}

// dialWithin opens a TCP connection and gives up after timeout. The socket gets
// a deadline of timeout for the handshake, which the library clears once the
// handshake is done.
func dialWithin(ctx context.Context, network, addr string, timeout time.Duration) (net.Conn, error) {
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// open opens a connection and a channel. It returns the error of ctx when
// ctx ends first.
func open(ctx context.Context, cfg Config, uri string, netDial func(network, addr string) (net.Conn, error)) (*amqp.Connection, *amqp.Channel, error) {
	fail := func(err error) (*amqp.Connection, *amqp.Channel, error) {
		// abort leaves the library with a socket error. The error of ctx is
		// what the caller needs to see.
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, nil, fmt.Errorf("dial %s:%d vhost %s: %w", cfg.Host, cfg.Port, cfg.VHost, err)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	hs := &handshake{}
	conn, err := amqp.DialConfig(uri, cfg.amqpConfig(hs.dial(netDial)))
	if err != nil {
		// The library leaves the connection open when it ends the handshake
		// itself, over a broker without PLAIN for example.
		if hs.Conn != nil {
			hs.Conn.Close()
		}
		return fail(hs.explain(err))
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fail(err)
	}
	return conn, ch, nil
}

// watch closes the connection when ctx ends. stop ends the watch. It returns
// once an abort that has already started has finished. An abort that ran
// later would close the connection that the next call, with another ctx, has
// just opened.
func (l *link) watch(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	unregister := context.AfterFunc(ctx, func() {
		defer close(done)
		l.abort()
	})
	return func() {
		if !unregister() {
			<-done
		}
	}
}

// abort closes the latest TCP connection. The library then returns from
// every call that waits for the broker or writes to the socket.
func (l *link) abort() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.raw != nil {
		l.raw.Close()
	}
}

// closeConn closes the AMQP connection conn, which runs over the link. It
// waits closeTimeout for the broker to confirm. A connection that is already
// closed is not an error.
func (l *link) closeConn(conn io.Closer) error {
	// The library has no timeout of its own for connection.close-ok. The timer
	// closes the TCP connection, and the library returns an error.
	done := make(chan struct{})
	timer := time.AfterFunc(closeTimeout, func() {
		defer close(done)
		l.abort()
	})
	err := conn.Close()
	timedOut := !timer.Stop()
	if timedOut {
		<-done
	}
	if timedOut && err != nil {
		return fmt.Errorf("broker did not confirm the close within %s: %w", closeTimeout, err)
	}
	// Only abort closes the TCP connection. The timer case has returned above.
	// Here net.ErrClosed means a cancelled context cut the connection. The
	// library shuts that connection down on a goroutine of its own. The close
	// can run before that goroutine finishes.
	if errors.Is(err, amqp.ErrClosed) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
