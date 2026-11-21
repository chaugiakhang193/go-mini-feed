// Package rabbitmq implements broker.Broker on one AMQP 0-9-1 connection.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

var _ broker.Broker = (*Client)(nil)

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
type Client struct {
	dial      func(ctx context.Context) (*session, error)
	sess      *session
	exchanges []string
}

// Dial connects once. A broker that is down is an error here, and Dial does
// not retry. The error names the host, port and vhost and never contains the
// password. The AMQP library takes no context, so ctx is checked before the
// connection attempt, which is bounded by the library's 30 s timeout.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	return dialWith(ctx, cfg, nil)
}

// dialWith is Dial with the function that opens the TCP connection. A nil
// netDial uses the library default.
func dialWith(ctx context.Context, cfg Config, netDial func(network, addr string) (net.Conn, error)) (*Client, error) {
	uri, err := buildURL(cfg)
	if err != nil {
		return nil, err
	}
	c := &Client{dial: func(ctx context.Context) (*session, error) {
		return connect(ctx, cfg, uri, netDial)
	}}
	sess, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	c.sess = sess
	return c, nil
}

// connect opens a connection and a channel.
func connect(ctx context.Context, cfg Config, uri string, netDial func(network, addr string) (net.Conn, error)) (*session, error) {
	fail := func(err error) (*session, error) {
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
// "amqp://host/lab" is vhost "lab"; "amqp://host/%2Flab" is vhost "/lab".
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
func (c *Client) DeclareExchange(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sess, err := c.current()
	if err != nil {
		return err
	}
	if err := sess.ch.ExchangeDeclare(name, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if !slices.Contains(c.exchanges, name) {
		c.exchanges = append(c.exchanges, name)
	}
	return nil
}

// Publish sends e.Body unchanged, as a transient message with no content type
// and without the mandatory or immediate flags.
func (c *Client) Publish(ctx context.Context, e broker.Envelope) error {
	sess, err := c.current()
	if err != nil {
		return err
	}
	return sess.ch.PublishWithContext(ctx, e.Exchange, e.RoutingKey, false, false, amqp.Publishing{Body: e.Body})
}

// Close closes the connection. A connection the broker or the network already
// closed counts as closed. Calling Close again does nothing.
func (c *Client) Close() error {
	if c.sess == nil {
		return nil
	}
	err := c.sess.conn.Close()
	c.sess = nil
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}

// current returns the open session, or amqp.ErrClosed after Close.
func (c *Client) current() (*session, error) {
	if c.sess == nil {
		return nil, amqp.ErrClosed
	}
	return c.sess, nil
}
