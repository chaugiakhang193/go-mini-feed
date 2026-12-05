// Package rabbitmq implements broker.Broker on one AMQP 0-9-1 connection.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"slices"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

var _ broker.Broker = (*Client)(nil)

// The wait before the first reconnection attempt of an outage is minBackoff.
// It doubles after every failed attempt up to maxBackoff. A broker that is
// down is tried every few seconds.
const (
	minBackoff = 200 * time.Millisecond
	maxBackoff = 5 * time.Second
)

// dialTimeout bounds the TCP connect and, with a deadline on the socket, the
// AMQP handshake. The library clears the deadline once the handshake is done.
// It is the timeout the library applies when it opens the connection itself.
const dialTimeout = 30 * time.Second

// closeTimeout bounds the wait for the broker to confirm a close. A broker
// that has not answered connection.close by then has its TCP connection
// closed.
const closeTimeout = 2 * time.Second

// Config says where and how to connect.
type Config struct {
	Host     string
	Port     int
	User     string
	Password string
	// VHost is the virtual host name as the broker knows it, such as "/lab".
	VHost string
	// Name is the connection name the management UI and rabbitmqctl show.
	Name string
}

// channel is the part of *amqp.Channel the client uses. Tests replace it.
type channel interface {
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
}

// session is one connection and the channel opened on it.
type session struct {
	conn io.Closer
	ch   channel
}

// Client publishes through one connection and one channel. It does not
// publish with confirms, and its messages are transient. Publish returns nil
// once the message is written to the socket.
//
// A Client is not safe for concurrent use. The gateway has one publisher.
// abort is the exception. The goroutine of context.AfterFunc runs it while
// the caller may be opening the next connection, and mu orders the two.
type Client struct {
	dial      func(ctx context.Context) (*session, error)
	wait      func(ctx context.Context, d time.Duration) error
	sess      *session
	exchanges []string
	vhost     string
	closed    bool

	// raw is the latest TCP connection. abort closes it.
	mu  sync.Mutex
	raw net.Conn
}

// Dial connects once. A broker that is down is an error here, and Dial does
// not retry. The error names the host, port and vhost and never contains the
// password.
//
// The AMQP library takes no context. Dial closes the TCP connection when ctx
// ends, and a handshake or a TCP connect that is still waiting returns the
// error of ctx. A broker that stays silent is bounded by dialTimeout.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	return dialWith(ctx, cfg, nil)
}

// dialWith is Dial with the function that opens the TCP connection. A nil
// netDial lets the client open it, with dialTimeout as the bound of the
// connect and of the handshake. Every connection opened here is one that
// abort can close.
func dialWith(ctx context.Context, cfg Config, netDial func(network, addr string) (net.Conn, error)) (*Client, error) {
	uri, err := buildURL(cfg)
	if err != nil {
		return nil, err
	}
	c := &Client{wait: sleep, vhost: cfg.VHost}
	c.dial = func(ctx context.Context) (*session, error) {
		return connect(ctx, cfg, uri, c.track(ctx, netDial))
	}
	defer c.watch(ctx)()
	sess, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	c.sess = sess
	return c, nil
}

// track returns netDial wrapped so that the connection it opens is the one
// abort closes. When ctx ends during the connect, abort runs while raw is
// still the previous connection. The new one is checked against ctx under
// the lock and closed when ctx has ended.
func (c *Client) track(ctx context.Context, netDial func(network, addr string) (net.Conn, error)) func(network, addr string) (net.Conn, error) {
	return func(network, addr string) (net.Conn, error) {
		conn, err := dialTCP(ctx, network, addr, netDial)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if err := ctx.Err(); err != nil {
			conn.Close()
			return nil, err
		}
		c.raw = conn
		return conn, nil
	}
}

// dialTCP opens the TCP connection. A nil netDial opens it the way the
// library does on its own. The connect is bounded by dialTimeout, and the
// socket gets a deadline of dialTimeout for the handshake. The library
// clears that deadline once the handshake is done. Unlike the library, the
// connect follows ctx.
func dialTCP(ctx context.Context, network, addr string, netDial func(network, addr string) (net.Conn, error)) (net.Conn, error) {
	if netDial != nil {
		return netDial(network, addr)
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

// connect opens a connection and a channel. It returns the error of ctx when
// ctx ends first.
func connect(ctx context.Context, cfg Config, uri string, netDial func(network, addr string) (net.Conn, error)) (*session, error) {
	fail := func(err error) (*session, error) {
		// abort leaves the library with a socket error. The error of ctx is
		// what the caller needs to see.
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, fmt.Errorf("dial %s:%d vhost %s: %w", cfg.Host, cfg.Port, cfg.VHost, err)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	conn, err := amqp.DialConfig(uri, cfg.amqpConfig(netDial))
	if err != nil {
		return fail(err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fail(err)
	}
	return &session{conn: conn, ch: ch}, nil
}

// amqpConfig returns the library settings for cfg.
func (cfg Config) amqpConfig(netDial func(network, addr string) (net.Conn, error)) amqp.Config {
	props := amqp.NewConnectionProperties()
	if cfg.Name != "" {
		props.SetClientConnectionName(cfg.Name)
	}
	return amqp.Config{Properties: props, Dial: netDial}
}

// buildURL returns the AMQP URL for cfg.
//
// The leading slash belongs to the vhost name and has to be escaped.
// "amqp://host/lab" is vhost "lab". "amqp://host/%2Flab" is vhost "/lab".
//
// A parse error from net/url quotes the whole URL, password included.
// buildURL parses the URL first and reports a bad one by host and port only.
func buildURL(cfg Config) (string, error) {
	userinfo := url.UserPassword(cfg.User, cfg.Password)
	uri := fmt.Sprintf("amqp://%s@%s:%d/%s", userinfo.String(), cfg.Host, cfg.Port, url.PathEscape(cfg.VHost))
	if _, err := url.Parse(uri); err != nil {
		return "", fmt.Errorf("host %q and port %d do not form a valid URL", cfg.Host, cfg.Port)
	}
	return uri, nil
}

// DeclareExchange declares a durable topic exchange and remembers its name.
// It returns the error of ctx when ctx ends before the broker has answered.
// The connection is closed in that case.
//
// A declaration that finds the connection closed (amqp.ErrClosed) ends the
// session. DeclareExchange then connects again the way Publish does, with the
// remembered exchanges declared on the new session, and declares name once
// more. A client left without a session by a cancelled reconnection connects
// again the same way before the declaration. Reconnection ends when ctx
// ends or the broker refuses the reconnection or a remembered declaration.
// A refusal during the declaration of name is returned immediately.
func (c *Client) DeclareExchange(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed {
		return amqp.ErrClosed
	}
	defer c.watch(ctx)()
	if c.sess == nil {
		if err := c.reconnect(ctx); err != nil {
			return err
		}
	}
	err := declareTopic(c.sess.ch, name)
	if err != nil && ctx.Err() == nil && errors.Is(err, amqp.ErrClosed) {
		log.Printf("WARN op=declare_failed exchange=%s err=%v", name, err)
		c.dropSession()
		if err := c.reconnect(ctx); err != nil {
			return err
		}
		err = declareTopic(c.sess.ch, name)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if !slices.Contains(c.exchanges, name) {
		c.exchanges = append(c.exchanges, name)
	}
	return nil
}

// declareTopic declares a durable topic exchange on ch.
func declareTopic(ch channel, name string) error {
	return ch.ExchangeDeclare(name, "topic", true, false, false, false, nil)
}

// Publish sends e.Body unchanged, as a transient message with no content type
// and without the mandatory or immediate flags.
//
// A publish error while ctx is alive ends the session. A channel can close
// while its connection stays open, and Publish treats every error the same
// way. It closes the connection, connects again, declares the exchanges again
// and sends the same envelope. It repeats this until the message is sent,
// ctx ends or the broker refuses the reconnection or a remembered
// declaration. A broker that stays down blocks Publish.
//
// A ctx that ends while Publish waits for the broker, or for room in the
// socket, closes the TCP connection. Publish returns the error of ctx.
func (c *Client) Publish(ctx context.Context, e broker.Envelope) error {
	if c.closed {
		return amqp.ErrClosed
	}
	// The check comes before the watch. A watch on a ctx that has already
	// ended would cut the connection that the next Publish still needs.
	if err := ctx.Err(); err != nil {
		return err
	}
	defer c.watch(ctx)()
	for {
		if c.sess != nil {
			err := c.sess.ch.PublishWithContext(ctx, e.Exchange, e.RoutingKey, false, false, amqp.Publishing{Body: e.Body})
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("WARN op=publish_failed exchange=%s err=%v", e.Exchange, err)
			c.dropSession()
		}
		if err := c.reconnect(ctx); err != nil {
			return err
		}
	}
}

// dropSession closes the connection of the failed session. Its close error
// adds nothing to the publish error that led here.
func (c *Client) dropSession() {
	c.sess.conn.Close()
	c.sess = nil
}

// reconnect waits, opens a new session and repeats with a longer wait until
// one opens, ctx ends or the broker refuses the reconnection or a remembered
// declaration. The wait starts at minBackoff for every outage. The
// log line of the success counts the failed attempts. They are not logged one
// by one.
func (c *Client) reconnect(ctx context.Context) error {
	started := time.Now()
	backoff := minBackoff
	for attempts := 1; ; attempts++ {
		if err := c.wait(ctx, backoff); err != nil {
			return err
		}
		sess, err := c.open(ctx)
		if err == nil {
			c.sess = sess
			log.Printf("op=broker_reconnected attempts=%d outage_ms=%d vhost=%s", attempts, time.Since(started).Milliseconds(), c.vhost)
			return nil
		}
		if refused(err) {
			return fmt.Errorf("reconnect vhost %s: %w", c.vhost, err)
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// refused reports whether err carries an AMQP code that a retry with the
// same parameters cannot clear. These are access refused (403, also the code
// of amqp.ErrCredentials and amqp.ErrVhost), not found (404), precondition
// failed (406) and not allowed (530). The list follows the retry notes on
// (*Error).Temporary in amqp091-go v1.15.0.
func refused(err error) bool {
	var amqpErr *amqp.Error
	if !errors.As(err, &amqpErr) {
		return false
	}
	switch amqpErr.Code {
	case amqp.AccessRefused, amqp.NotFound, amqp.PreconditionFailed, amqp.NotAllowed:
		return true
	default:
		return false
	}
}

// open dials and declares every remembered exchange on the new session, in
// the order they were first declared. A session that cannot declare them is
// closed and reported as failed.
func (c *Client) open(ctx context.Context) (*session, error) {
	sess, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	for _, name := range c.exchanges {
		if err := declareTopic(sess.ch, name); err != nil {
			sess.conn.Close()
			return nil, err
		}
	}
	return sess, nil
}

// sleep waits for d or until ctx ends, and returns the context error in that
// case.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// watch closes the connection when ctx ends. stop ends the watch. It returns
// once an abort that has already started has finished. An abort that ran
// later would close the connection that the next call, with another ctx, has
// just opened.
func (c *Client) watch(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	unregister := context.AfterFunc(ctx, func() {
		defer close(done)
		c.abort()
	})
	return func() {
		if !unregister() {
			<-done
		}
	}
}

// abort closes the latest TCP connection. The library then returns from
// every call that waits for the broker or writes to the socket.
func (c *Client) abort() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.raw != nil {
		c.raw.Close()
	}
}

// Close closes the connection and ends reconnection. Publish returns
// amqp.ErrClosed afterwards. A connection the broker or the network already
// closed counts as closed, and so does a connection that a cancelled context
// already cut. Calling Close again does nothing.
//
// Close waits closeTimeout for the broker to confirm the close. A broker that
// has not answered by then has its TCP connection closed, and Close returns
// an error that says the close was not confirmed. The last packet written
// may not have reached the broker in that case.
func (c *Client) Close() error {
	c.closed = true
	if c.sess == nil {
		return nil
	}
	// The library has no timeout of its own for connection.close-ok. The timer
	// closes the TCP connection, and the library returns an error.
	timer := time.AfterFunc(closeTimeout, c.abort)
	err := c.sess.conn.Close()
	timedOut := !timer.Stop()
	c.sess = nil
	if timedOut && err != nil {
		return fmt.Errorf("broker did not confirm the close within %s: %w", closeTimeout, err)
	}
	// Only abort closes the TCP connection. The timer case has returned above.
	// Here net.ErrClosed means a cancelled context cut the connection. The
	// library shuts that connection down on a goroutine of its own. Close can
	// run before that goroutine finishes.
	if errors.Is(err, amqp.ErrClosed) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
