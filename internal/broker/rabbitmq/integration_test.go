package rabbitmq

import (
	"context"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/joho/godotenv"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
)

// requireBroker skips the test unless RABBITMQ_INTEGRATION=1 and returns the
// settings of the local stack from .env and configs/config.yaml.
func requireBroker(t *testing.T) Config {
	t.Helper()
	if os.Getenv("RABBITMQ_INTEGRATION") != "1" {
		t.Skip("set RABBITMQ_INTEGRATION=1 and start the stack (make up) to run this test")
	}
	// A missing .env is fine when the variables are already in the environment.
	_ = godotenv.Load("../../../.env")
	env, err := config.LoadEnv()
	require.NoError(t, err)
	app, err := config.LoadApp("../../../configs/config.yaml")
	require.NoError(t, err)
	return Config{
		Host:     env.RabbitMQHost,
		Port:     env.RabbitMQPort,
		User:     env.RabbitMQUser,
		Password: env.RabbitMQPassword,
		VHost:    app.RabbitMQ.VHost,
		Name:     "feed-gateway-test",
	}
}

// openQueue opens its own connection, declares a durable queue bound to
// exchange with "#" and empties it. The queue is deleted when the test ends.
func openQueue(t *testing.T, cfg Config, exchange, queue string) *amqp.Channel {
	t.Helper()
	uri, err := buildURL(cfg)
	require.NoError(t, err)
	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)

	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.QueueBind(queue, "#", exchange, false, nil))
	_, err = ch.QueuePurge(queue, false)
	require.NoError(t, err)
	t.Cleanup(func() {
		// Cleanups run last to first. The connection is still open here.
		ch.QueueDelete(queue, false, false, false)
		ch.ExchangeDelete(exchange, false, false)
	})
	return ch
}

// waitForDepth waits until queue holds want messages. A publish without
// confirms can return before the broker has queued the message.
func waitForDepth(t *testing.T, ch *amqp.Channel, queue string, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		return err == nil && q.Messages >= want
	}, 5*time.Second, 10*time.Millisecond, "queue %s did not reach %d messages", queue, want)
}

func TestIntegrationIdleSyncReopensAClosedPublisherChannel(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Confirm = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	const exchange = "it_closed_publisher"
	require.NoError(t, c.DeclareExchange(ctx, exchange))
	openQueue(t, cfg, exchange, exchange+"_q")
	old := c.sess
	ch := old.ch.(*amqp.Channel)
	err = ch.ExchangeDeclare(exchange, "fanout", true, false, false, false, nil)
	var amqpErr *amqp.Error
	require.ErrorAs(t, err, &amqpErr)
	require.Equal(t, amqp.PreconditionFailed, amqpErr.Code)
	require.True(t, ch.IsClosed())
	require.False(t, old.conn.(*amqp.Connection).IsClosed())

	assert.Error(t, c.Health())
	require.NoError(t, c.Sync(ctx))
	assert.NotSame(t, old, c.sess)
	assert.NoError(t, c.Health())
}

func TestIntegrationPublishKeepsTheBytes(t *testing.T) {
	cfg := requireBroker(t)
	ctx := context.Background()
	client, err := Dial(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.DeclareExchange(ctx, "it_raw"))
	ch := openQueue(t, cfg, "it_raw", "it_raw_q")

	bodies := [][]byte{
		[]byte("8=FIX.4.4\x019=5\x0135=0\x0110=000\x01"),
		[]byte("line one\nline two\x01\n"),
		{0x00, 0x01, 0x0a, 0xff, 0x0d, 0x0a},
	}
	for _, body := range bodies {
		require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_raw", RoutingKey: "all", Body: body}))
	}
	waitForDepth(t, ch, "it_raw_q", len(bodies))

	for i, want := range bodies {
		msg, ok, err := ch.Get("it_raw_q", true)
		require.NoError(t, err)
		require.True(t, ok, "message %d is missing", i)
		assert.Equal(t, want, msg.Body, "message %d", i)
	}
}

func TestIntegrationPublishSurvivesADroppedConnection(t *testing.T) {
	cfg := requireBroker(t)
	ctx := context.Background()
	// netDial keeps every TCP connection so the test can cut one from outside.
	var conns []net.Conn
	netDial := func(network, addr string) (net.Conn, error) {
		conn, err := amqp.DefaultDial(5*time.Second)(network, addr)
		if err == nil {
			conns = append(conns, conn)
		}
		return conn, err
	}
	client, err := dialWith(ctx, cfg, netDial)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.DeclareExchange(ctx, "it_reconnect"))
	ch := openQueue(t, cfg, "it_reconnect", "it_reconnect_q")

	require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_reconnect", RoutingKey: "all", Body: []byte("m1")}))
	require.Len(t, conns, 1)
	require.NoError(t, conns[0].Close())
	// A reconnection that keeps failing would retry forever. The deadline
	// turns that into a test failure.
	reconnectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	start := time.Now()
	err = client.Publish(reconnectCtx, broker.Envelope{Exchange: "it_reconnect", RoutingKey: "all", Body: []byte("m2")})

	require.NoError(t, err)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Len(t, conns, 2, "one connection before the cut and one after")
	waitForDepth(t, ch, "it_reconnect_q", 2)
	for _, want := range []string{"m1", "m2"} {
		msg, ok, err := ch.Get("it_reconnect_q", true)
		require.NoError(t, err)
		require.True(t, ok, "message %s is missing", want)
		assert.Equal(t, want, string(msg.Body))
	}
}

// A connection that drops before the first declaration leaves the client
// with a dead session. The declaration has to open a new one.
func TestIntegrationDeclareExchangeSurvivesADroppedConnection(t *testing.T) {
	cfg := requireBroker(t)
	ctx := context.Background()
	var conns []net.Conn
	netDial := func(network, addr string) (net.Conn, error) {
		conn, err := amqp.DefaultDial(5*time.Second)(network, addr)
		if err == nil {
			conns = append(conns, conn)
		}
		return conn, err
	}
	client, err := dialWith(ctx, cfg, netDial)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.Len(t, conns, 1)
	require.NoError(t, conns[0].Close())
	// The library marks the connection closed on its reader goroutine. A
	// declaration sent before that fails with the socket error instead.
	amqpConn := client.sess.conn.(*amqp.Connection)
	require.Eventually(t, amqpConn.IsClosed, 5*time.Second, 10*time.Millisecond)
	declareCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	err = client.DeclareExchange(declareCtx, "it_declare_reconnect")

	require.NoError(t, err)
	assert.Len(t, conns, 2, "one connection before the cut and one after")
	ch := openQueue(t, cfg, "it_declare_reconnect", "it_declare_reconnect_q")
	require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_declare_reconnect", RoutingKey: "all", Body: []byte("m1")}))
	waitForDepth(t, ch, "it_declare_reconnect_q", 1)
}

func TestIntegrationReconnectReportsARefusal(t *testing.T) {
	cfg := requireBroker(t)
	ctx := context.Background()
	var conns []net.Conn
	netDial := func(network, addr string) (net.Conn, error) {
		conn, err := amqp.DefaultDial(5*time.Second)(network, addr)
		if err == nil {
			conns = append(conns, conn)
		}
		return conn, err
	}
	client, err := dialWith(ctx, cfg, netDial)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	exchange := "it_refused_redeclaration"
	require.NoError(t, client.DeclareExchange(ctx, exchange))
	uri, err := buildURL(cfg)
	require.NoError(t, err)
	admin, err := amqp.Dial(uri)
	require.NoError(t, err)
	t.Cleanup(func() { admin.Close() })
	ch, err := admin.Channel()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ch.ExchangeDelete(exchange, false, false)) })
	require.NoError(t, ch.ExchangeDelete(exchange, false, false))
	require.NoError(t, ch.ExchangeDeclare(exchange, "direct", true, false, false, false, nil))

	require.Len(t, conns, 1)
	require.NoError(t, conns[0].Close())
	require.Eventually(t, client.sess.conn.(*amqp.Connection).IsClosed, 5*time.Second, 10*time.Millisecond)
	declareCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	started := time.Now()

	err = client.DeclareExchange(declareCtx, "it_after_refusal")

	var refusal *amqp.Error
	if assert.ErrorAs(t, err, &refusal) {
		assert.Equal(t, amqp.PreconditionFailed, refusal.Code)
	}
	assert.Less(t, time.Since(started), 2*time.Second)
	assert.Len(t, conns, 2, "one connection before the cut and one after")
}

// The connection is cut again and again while messages go out. Every message
// arrives, and the first copies are in order.
func TestIntegrationSyncDeliversEverythingAcrossCuts(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Confirm = true
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var conns []net.Conn
	netDial := func(network, addr string) (net.Conn, error) {
		conn, err := amqp.DefaultDial(5*time.Second)(network, addr)
		if err == nil {
			conns = append(conns, conn)
		}
		return conn, err
	}
	client, err := dialWith(ctx, cfg, netDial)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.DeclareExchange(ctx, "it_confirm"))
	ch := openQueue(t, cfg, "it_confirm", "it_confirm_q")

	const n = 3000
	for i := range n {
		if i%1000 == 700 {
			require.NoError(t, conns[len(conns)-1].Close())
		}
		require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_confirm", RoutingKey: "all", Body: []byte(strconv.Itoa(i))}))
	}
	require.NoError(t, client.Sync(ctx))

	assert.Len(t, conns, 4, "one connection and one more after each cut")
	next, copies := 0, 0
	for {
		msg, ok, err := ch.Get("it_confirm_q", true)
		require.NoError(t, err)
		if !ok {
			break
		}
		got, err := strconv.Atoi(string(msg.Body))
		require.NoError(t, err)
		if got < next {
			copies++
			continue
		}
		require.Equal(t, next, got, "a message is missing")
		next++
	}
	assert.Equal(t, n, next)
	t.Logf("%d messages, %d copies", n, copies)
}

func TestIntegrationSyncReportsAMissingExchange(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Confirm = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := Dial(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_no_such_exchange", Body: []byte("m1")}))

	err = client.Sync(ctx)

	var refusal *amqp.Error
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, amqp.NotFound, refusal.Code)
}

func TestIntegrationMandatoryCountsMessagesWithoutAQueue(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Confirm, cfg.Mandatory = true, true
	ctx := context.Background()
	client, err := Dial(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.DeclareExchange(ctx, "it_unbound"))
	publish := func() {
		require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_unbound", RoutingKey: "all", Body: []byte("m1")}))
		require.NoError(t, client.Sync(ctx))
	}
	publish()
	assert.Equal(t, uint64(1), client.Returned())

	ch := openQueue(t, cfg, "it_unbound", "it_unbound_q")
	publish()

	assert.Equal(t, uint64(1), client.Returned())
	msg, ok, err := ch.Get("it_unbound_q", true)
	require.NoError(t, err)
	require.True(t, ok, "a confirmed message is in the queue")
	assert.Equal(t, amqp.Persistent, msg.DeliveryMode)
}

// The first message is written to disk, and returns of the messages behind it
// arrive before its confirm. The library reads no confirm while a return
// finds no room.
func TestIntegrationSyncTakesAReturnForEveryUnconfirmedMessage(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Confirm, cfg.Mandatory = true, true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := Dial(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, client.DeclareExchange(ctx, "it_returns"))
	ch := openQueue(t, cfg, "it_returns", "it_returns_q")
	require.NoError(t, ch.QueueBind("it_returns_q", "all", "it_returns", false, nil))
	require.NoError(t, ch.QueueUnbind("it_returns_q", "#", "it_returns", nil))
	publish := func(key string) {
		require.NoError(t, client.Publish(ctx, broker.Envelope{Exchange: "it_returns", RoutingKey: key, Body: []byte("m")}))
	}
	publish("all")
	for range maxUnconfirmed - 1 {
		publish("unbound")
	}

	require.NoError(t, client.Sync(ctx))

	assert.Equal(t, uint64(maxUnconfirmed-1), client.Returned())
}
