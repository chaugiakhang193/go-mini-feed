package rabbitmq

import (
	"context"
	"errors"
	"net"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

type declareCall struct {
	name, kind                            string
	durable, autoDelete, internal, noWait bool
	args                                  amqp.Table
}

type publishCall struct {
	exchange, key        string
	mandatory, immediate bool
	msg                  amqp.Publishing
}

// fakeChannel records the calls a Client makes on its channel.
type fakeChannel struct {
	declares   []declareCall
	publishes  []publishCall
	declareErr error
	publishErr error
}

func (f *fakeChannel) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	f.declares = append(f.declares, declareCall{name, kind, durable, autoDelete, internal, noWait, args})
	return f.declareErr
}

func (f *fakeChannel) PublishWithContext(_ context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	f.publishes = append(f.publishes, publishCall{exchange, key, mandatory, immediate, msg})
	return f.publishErr
}

// fakeConn counts the Close calls and returns err from each.
type fakeConn struct {
	closes int
	err    error
}

func (f *fakeConn) Close() error {
	f.closes++
	return f.err
}

func clientOn(ch *fakeChannel, conn *fakeConn) *Client {
	return &Client{sess: &session{conn: conn, ch: ch}}
}

func TestDeclareExchangeIsADurableTopic(t *testing.T) {
	ch := &fakeChannel{}
	c := clientOn(ch, &fakeConn{})

	require.NoError(t, c.DeclareExchange(context.Background(), "demo_all_raw"))

	want := declareCall{name: "demo_all_raw", kind: "topic", durable: true}
	assert.Equal(t, []declareCall{want}, ch.declares)
}

func TestDeclareExchangeReturnsTheBrokerError(t *testing.T) {
	boom := errors.New("precondition failed")
	c := clientOn(&fakeChannel{declareErr: boom}, &fakeConn{})

	err := c.DeclareExchange(context.Background(), "demo_all_raw")

	assert.ErrorIs(t, err, boom)
	assert.Empty(t, c.exchanges, "a failed declaration is not remembered")
}

func TestDeclareExchangeRemembersEachNameOnce(t *testing.T) {
	c := clientOn(&fakeChannel{}, &fakeConn{})

	for _, name := range []string{"a", "b", "a"} {
		require.NoError(t, c.DeclareExchange(context.Background(), name))
	}

	assert.Equal(t, []string{"a", "b"}, c.exchanges)
}

func TestPublishSendsTheBodyUnchanged(t *testing.T) {
	ch := &fakeChannel{}
	c := clientOn(ch, &fakeConn{})
	body := []byte("8=FIX.4.4\x0135=0\x01\nend")

	err := c.Publish(context.Background(), broker.Envelope{Exchange: "demo_all_raw", RoutingKey: "all", Body: body})

	require.NoError(t, err)
	require.Len(t, ch.publishes, 1)
	got := ch.publishes[0]
	assert.Equal(t, "demo_all_raw", got.exchange)
	assert.Equal(t, "all", got.key)
	assert.False(t, got.mandatory)
	assert.False(t, got.immediate)
	assert.Equal(t, body, got.msg.Body)
	assert.Zero(t, got.msg.DeliveryMode, "messages are transient")
	assert.Empty(t, got.msg.ContentType)
}

func TestPublishReturnsThePublishError(t *testing.T) {
	boom := errors.New("write failed")
	c := clientOn(&fakeChannel{publishErr: boom}, &fakeConn{})

	err := c.Publish(context.Background(), broker.Envelope{Exchange: "x", RoutingKey: "k", Body: []byte("b")})

	assert.ErrorIs(t, err, boom)
}

func TestCloseTreatsAClosedConnectionAsClosed(t *testing.T) {
	assert.NoError(t, clientOn(&fakeChannel{}, &fakeConn{err: amqp.ErrClosed}).Close())

	other := errors.New("socket reset")
	assert.ErrorIs(t, clientOn(&fakeChannel{}, &fakeConn{err: other}).Close(), other)
}

func TestCloseTwiceClosesTheConnectionOnce(t *testing.T) {
	conn := &fakeConn{}
	c := clientOn(&fakeChannel{}, conn)

	assert.NoError(t, c.Close())
	assert.NoError(t, c.Close())

	assert.Equal(t, 1, conn.closes)
}

func TestUseAfterCloseReportsAClosedConnection(t *testing.T) {
	c := clientOn(&fakeChannel{}, &fakeConn{})
	require.NoError(t, c.Close())

	assert.ErrorIs(t, c.Publish(context.Background(), broker.Envelope{}), amqp.ErrClosed)
	assert.ErrorIs(t, c.DeclareExchange(context.Background(), "x"), amqp.ErrClosed)
}

func TestBuildURL(t *testing.T) {
	cfg := Config{Host: "localhost", Port: 5673, User: "lab", Password: "lab", VHost: "/lab"}

	uri, err := buildURL(cfg)

	require.NoError(t, err)
	assert.Equal(t, "amqp://lab:lab@localhost:5673/%2Flab", uri)
}

func TestBuildURLErrorHidesThePassword(t *testing.T) {
	cfg := Config{Host: "bad host", Port: 5673, User: "lab", Password: "s3cr3t-value", VHost: "/lab"}

	_, err := buildURL(cfg)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cr3t-value")
	assert.Contains(t, err.Error(), "bad host")
}

func TestConnectionNameIsAdvertisedToTheBroker(t *testing.T) {
	cfg := Config{Name: "feed-gateway"}

	got := cfg.amqpConfig(nil)

	assert.Equal(t, "feed-gateway", got.Properties["connection_name"])
}

func TestDialErrorNamesTheBrokerAndHidesThePassword(t *testing.T) {
	cfg := Config{Host: "localhost", Port: 5673, User: "lab", Password: "s3cr3t-value", VHost: "/lab"}
	refused := func(string, string) (net.Conn, error) { return nil, errors.New("connection refused") }

	_, err := dialWith(context.Background(), cfg, refused)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "dial localhost:5673 vhost /lab")
	assert.Contains(t, err.Error(), "connection refused")
	assert.NotContains(t, err.Error(), "s3cr3t-value")
}

func TestDialStopsWhenTheContextHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dialed := false
	netDial := func(string, string) (net.Conn, error) { dialed = true; return nil, errors.New("unreachable") }

	_, err := dialWith(ctx, Config{Host: "localhost", Port: 5673}, netDial)

	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, dialed)
}
