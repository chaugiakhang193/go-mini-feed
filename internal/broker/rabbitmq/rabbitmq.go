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
	"sync/atomic"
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
	// Confirm makes a Client send persistent messages in confirm mode. Sync
	// then says when the broker has them.
	Confirm bool
	// Mandatory makes the broker return a message that no queue is bound for.
	// The Client counts and logs them. It needs Confirm.
	Mandatory bool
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
	receipts
	isClosed func() bool
	blocked  atomic.Bool
}

// Client publishes through one connection and one channel. Publish returns
// nil once the message is written to the socket. Whether the broker has it is
// known after Sync, and only with Config.Confirm. Without it the messages are
// transient, and those on their way when the connection breaks are lost.
//
// A Client is not safe for concurrent use, except for Health and Returned.
// Each of the binaries has one publisher.
type Client struct {
	dial      func(ctx context.Context) (*session, error)
	wait      func(ctx context.Context, d time.Duration) error
	sess      *session
	exchanges []string
	vhost     string
	closed    bool

	confirm, mandatory bool
	// unconfirmed holds the sent messages the broker has not confirmed yet,
	// oldest first.
	unconfirmed []broker.Envelope
	returned    atomic.Uint64
	// live is sess for Health, which runs on other goroutines.
	live atomic.Pointer[session]
	link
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
	c := &Client{wait: sleep, vhost: cfg.VHost, confirm: cfg.Confirm, mandatory: cfg.Mandatory}
	c.dial = func(ctx context.Context) (*session, error) {
		return connect(ctx, cfg, uri, c.track(ctx, netDial))
	}
	defer c.watch(ctx)()
	sess, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	c.use(sess)
	return c, nil
}

// connect opens a session. It returns the error of ctx when ctx ends first.
func connect(ctx context.Context, cfg Config, uri string, netDial func(network, addr string) (net.Conn, error)) (*session, error) {
	conn, ch, err := open(ctx, cfg, uri, netDial)
	if err != nil {
		return nil, err
	}
	s := &session{conn: conn, ch: ch, isClosed: func() bool {
		return ch.IsClosed() || conn.IsClosed()
	}}
	go s.watchBlocked(cfg.VHost, conn.NotifyBlocked(make(chan amqp.Blocking, 1)))
	if !cfg.Confirm {
		return s, nil
	}
	if s.receipts, err = confirmMode(ch); err != nil {
		conn.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, err
	}
	return s, nil
}

// use makes sess the session of the client. A nil sess leaves it without one.
func (c *Client) use(sess *session) {
	c.sess = sess
	c.live.Store(sess)
}

// amqpConfig returns the library settings for cfg.
func (cfg Config) amqpConfig(netDial func(network, addr string) (net.Conn, error)) amqp.Config {
	props := amqp.NewConnectionProperties()
	if cfg.Name != "" {
		props.SetClientConnectionName(cfg.Name)
	}
	auth := &plainAuth{PlainAuth: amqp.PlainAuth{Username: cfg.User, Password: cfg.Password}, props: props}
	return amqp.Config{Properties: props, SASL: []amqp.Authentication{auth}, Dial: netDial}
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
// A declaration that fails without a refusal ends the session. The usual
// reason is a connection that was closed before it or broke before the answer.
// DeclareExchange then connects again the way Publish does, with the remembered
// exchanges declared on the new session, and declares name once more. It
// returns any error of the second declaration. A client left without a session
// by a cancelled reconnection connects again the same way before the
// declaration. Reconnection ends when ctx ends or the broker refuses the
// reconnection or a remembered declaration. A refusal during the declaration
// of name is returned immediately.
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
	if err != nil && ctx.Err() == nil && !refused(err) {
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

// Publish sends e.Body unchanged and with no content type. With
// Config.Confirm the message is persistent and stays with the client until
// the broker confirms it. Publish calls Sync first when maxUnconfirmed
// messages wait for their confirm.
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
	if len(c.unconfirmed) >= maxUnconfirmed {
		if err := c.Sync(ctx); err != nil {
			return err
		}
	}
	defer c.watch(ctx)()
	for {
		if c.sess != nil {
			err := c.send(ctx, c.sess, e)
			if err == nil {
				if c.confirm {
					c.unconfirmed = append(c.unconfirmed, e)
				}
				return nil
			}
			if ctx.Err() != nil {
				if c.confirm {
					c.dropSession()
				}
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

// send writes e to the socket of s.
func (c *Client) send(ctx context.Context, s *session, e broker.Envelope) error {
	msg := amqp.Publishing{Body: e.Body}
	if c.confirm {
		msg.DeliveryMode = amqp.Persistent
	}
	return s.ch.PublishWithContext(ctx, e.Exchange, e.RoutingKey, c.mandatory, false, msg)
}

// dropSession retires a failed session. The operation that failed has the
// error that explains why it was retired.
func (c *Client) dropSession() {
	s := c.sess
	c.use(nil)
	c.closeSession(s)
}

// closeSession collects the returns still buffered when a session ends.
func (c *Client) closeSession(s *session) error {
	err := c.closeConn(s.conn)
	c.countReturns(s)
	return err
}

// reconnect waits, opens a new session and repeats with a longer wait until
// one opens, ctx ends or the broker refuses the reconnection or a remembered
// declaration. The wait starts at minBackoff for every outage. The
// log line of the success counts the failed attempts. They are not logged one
// by one.
func (c *Client) reconnect(ctx context.Context) error {
	sess, err := retry(ctx, c.wait, "op=broker_reconnected", c.vhost, c.open)
	if err != nil {
		return err
	}
	c.use(sess)
	return nil
}

// retry is the loop of reconnect for anything that open can connect. success
// starts the log line of the attempt that worked.
func retry[T any](ctx context.Context, wait func(context.Context, time.Duration) error, success, vhost string, open func(context.Context) (T, error)) (T, error) {
	var none T
	started := time.Now()
	backoff := minBackoff
	for attempts := 1; ; attempts++ {
		if err := wait(ctx, backoff); err != nil {
			return none, err
		}
		opened, err := open(ctx)
		if err == nil {
			log.Printf("%s attempts=%d outage_ms=%d vhost=%s", success, attempts, time.Since(started).Milliseconds(), vhost)
			return opened, nil
		}
		if refused(err) {
			return none, fmt.Errorf("reconnect vhost %s: %w", vhost, err)
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// refused reports whether the broker gave an answer that a retry with the same
// parameters cannot clear. It closes the connection or the channel with access
// refused (403, a wrong password), not found (404), precondition failed (406)
// or not allowed (530, a vhost that is missing or closed to the user). The
// list follows the retry notes on (*Error).Temporary in amqp091-go v1.15.0.
//
// It can also offer no PLAIN in connection.start, which the library reports as
// ErrSASL. The other errors of the library itself have Server unset and are no
// refusal. ErrCredentials and ErrVhost have the code 403 and can mean a network
// that broke during the handshake.
func refused(err error) bool {
	if errors.Is(err, amqp.ErrSASL) {
		return true
	}
	var amqpErr *amqp.Error
	if !errors.As(err, &amqpErr) || !amqpErr.Server {
		return false
	}
	switch amqpErr.Code {
	case amqp.AccessRefused, amqp.NotFound, amqp.PreconditionFailed, amqp.NotAllowed:
		return true
	default:
		return false
	}
}

// open dials, declares every remembered exchange on the new session, in the
// order they were first declared, and sends the unconfirmed messages again. A
// session that fails on the way is closed and reported as failed.
func (c *Client) open(ctx context.Context) (*session, error) {
	sess, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	for _, name := range c.exchanges {
		if err := declareTopic(sess.ch, name); err != nil {
			c.closeSession(sess)
			return nil, err
		}
	}
	for _, e := range c.unconfirmed {
		if err := c.send(ctx, sess, e); err != nil {
			c.closeSession(sess)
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

// Close closes the connection and ends reconnection. Publish returns
// amqp.ErrClosed afterwards. A connection the broker or the network already
// closed counts as closed, and so does a connection that a cancelled context
// already cut. Calling Close again does nothing.
//
// Close waits closeTimeout for the broker to confirm the close. A broker that
// has not answered by then has its TCP connection closed, and Close returns
// an error that says the close was not confirmed. The last packet written
// may not have reached the broker in that case. Close does not wait for
// confirms.
func (c *Client) Close() error {
	c.closed = true
	if c.sess == nil {
		return nil
	}
	s := c.sess
	c.use(nil)
	return c.closeSession(s)
}
