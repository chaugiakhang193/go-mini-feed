package rabbitmq

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/monitor"
)

// openInput declares a queue through DialConsumer and returns the consumer
// with a second connection for the test. Queue and exchange are deleted when
// the test ends.
func openInput(t *testing.T, cfg Config, name string, prefetch int) (*Consumer, *amqp.Channel, Queue) {
	t.Helper()
	q := Queue{Name: name + "_q", Exchange: name, BindingKey: "#", Prefetch: prefetch}
	uri, err := buildURL(cfg)
	require.NoError(t, err)
	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)
	t.Cleanup(func() {
		ch.QueueDelete(q.Name, false, false, false)
		ch.ExchangeDelete(q.Exchange, false, false)
	})
	c, err := DialConsumer(context.Background(), cfg, q)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	_, err = ch.QueuePurge(q.Name, false)
	require.NoError(t, err)
	return c, ch, q
}

// send publishes the bodies 1 to n.
func send(t *testing.T, ch *amqp.Channel, q Queue, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		msg := amqp.Publishing{Body: fmt.Appendf(nil, "%d", i)}
		require.NoError(t, ch.PublishWithContext(context.Background(), q.Exchange, "all", false, false, msg))
	}
}

func TestIntegrationConsumerLeavesUnansweredMessagesInTheQueue(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_consume", 10)
	send(t, ch, q, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var kept []broker.Message

	err := c.Run(ctx, func(m broker.Message) {
		// 1 and 3 are done. 2, 4 and 5 stay without an answer.
		if s := string(m.Body); s == "1" || s == "3" {
			assert.NoError(t, m.Ack())
		} else {
			kept = append(kept, m)
		}
		if string(m.Body) == "5" {
			cancel()
		}
	})
	require.NoError(t, err)
	require.Len(t, kept, 3)

	// The channel is still open after Run. An answer given now counts.
	require.NoError(t, kept[0].Ack())
	require.NoError(t, c.Close())

	waitForDepth(t, ch, q.Name, 2)
	for _, want := range []string{"4", "5"} {
		msg, ok, err := ch.Get(q.Name, true)
		require.NoError(t, err)
		require.True(t, ok, "message %s is missing", want)
		assert.Equal(t, want, string(msg.Body))
		assert.True(t, msg.Redelivered)
	}
}

func TestIntegrationConsumerRequeuesAndRejects(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_settle", 1)
	send(t, ch, q, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got []string

	err := c.Run(ctx, func(m broker.Message) {
		got = append(got, fmt.Sprintf("%s redelivered=%t", m.Body, m.Redelivered))
		switch {
		case string(m.Body) == "1" && !m.Redelivered:
			assert.NoError(t, m.Requeue())
		case string(m.Body) == "1":
			assert.NoError(t, m.Ack())
		default:
			assert.NoError(t, m.Reject())
			cancel()
		}
	})

	require.NoError(t, err)
	assert.Equal(t, []string{"1 redelivered=false", "1 redelivered=true", "2 redelivered=false"}, got)
	require.NoError(t, c.Close())
	state, err := ch.QueueDeclarePassive(q.Name, true, false, false, false, nil)
	require.NoError(t, err)
	assert.Zero(t, state.Messages, "an acked and a rejected message are gone")
}

// The broker sends no more than prefetch messages ahead of the answers.
func TestIntegrationConsumerHonoursThePrefetch(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_prefetch", 3)
	send(t, ch, q, 10)
	waitForDepth(t, ch, q.Name, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	calls := 0

	err := c.Run(ctx, func(broker.Message) { calls++ })

	require.NoError(t, err)
	assert.Equal(t, 3, calls)
}

func TestIntegrationConsumerReportsADeletedQueue(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_deleted", 1)
	send(t, ch, q, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := c.Run(ctx, func(m broker.Message) {
		assert.NoError(t, m.Ack())
		_, err := ch.QueueDelete(q.Name, false, false, false)
		assert.NoError(t, err)
	})

	assert.ErrorIs(t, err, errCancelled)
}

func TestIntegrationConsumerReportsALostConnection(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_lost", 1)
	send(t, ch, q, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := c.Run(ctx, func(broker.Message) { c.abort() })

	require.Error(t, err)
	assert.NoError(t, ctx.Err(), "Run waited for its context instead of reporting the loss")
	assert.NotErrorIs(t, err, errCancelled)
	assert.Error(t, c.Health())
	assert.NoError(t, c.Close())

	// The message had no answer. The next consumer gets it again.
	again, err := RedialConsumer(ctx, cfg, q)
	require.NoError(t, err)
	require.NoError(t, again.Run(ctx, func(m broker.Message) {
		assert.NoError(t, again.Health())
		assert.True(t, m.Redelivered)
		assert.NoError(t, m.Ack())
		cancel()
	}))
	assert.NoError(t, again.Close())
}

// heldConsumerWrite lets the broker continue serving other connections while
// one consumer waits for a reply or for room in its socket.
type heldConsumerWrite struct {
	net.Conn
	method    uint16
	reached   chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *heldConsumerWrite) Write(p []byte) (int, error) {
	if len(p) >= 11 && p[0] == 1 && binary.BigEndian.Uint16(p[7:9]) == 60 &&
		binary.BigEndian.Uint16(p[9:11]) == c.method {
		// A consume request without a reply holds the subscription RPC.
		close(c.reached)
		if c.method == 20 {
			return len(p), nil
		}
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *heldConsumerWrite) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func TestIntegrationConsumerCancellationReleasesAMQPCalls(t *testing.T) {
	cfg := requireBroker(t)
	for _, tc := range []struct {
		name   string
		method uint16
	}{
		{name: "consume", method: 20},
		{name: "nack", method: 120},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ch, q := openInput(t, cfg, "it_stalled_"+tc.name, 1)
			reached, closed := make(chan struct{}), make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c, err := dialConsumerWith(ctx, cfg, q, func(network, addr string) (net.Conn, error) {
				conn, err := net.Dial(network, addr)
				if err != nil {
					return nil, err
				}
				return &heldConsumerWrite{Conn: conn, method: tc.method, reached: reached, closed: closed}, nil
			})
			require.NoError(t, err)
			done := make(chan error, 1)
			defer c.abort()
			go func() {
				done <- c.Run(ctx, func(m broker.Message) { _ = m.Requeue() })
			}()
			send(t, ch, q, 1)
			select {
			case <-reached:
			case <-time.After(3 * time.Second):
				t.Fatal("the consumer never reached the held AMQP call")
			}
			cancel()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(closeTimeout + time.Second):
				t.Fatal("Run was still waiting 3s after cancellation")
			}
		})
	}
}

func TestIntegrationConsumerHealthTracksTheSubscription(t *testing.T) {
	cfg := requireBroker(t)
	c, ch, q := openInput(t, cfg, "it_subscription_health", 1)
	var current atomic.Pointer[Consumer]
	current.Store(c)
	server, err := monitor.Start("127.0.0.1:0", monitor.Checks{
		"input": func() error { return current.Load().Health() },
	})
	require.NoError(t, err)
	defer server.Close()
	client := &http.Client{Timeout: time.Second}
	status := func() int {
		res, err := client.Get("http://" + server.Addr() + "/health")
		if err != nil {
			return 0
		}
		res.Body.Close()
		return res.StatusCode
	}
	assert.Equal(t, http.StatusServiceUnavailable, status(), "before consume-ok")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, func(broker.Message) {}) }()
	require.Eventually(t, func() bool { return status() == http.StatusOK }, time.Second, 10*time.Millisecond)
	_, err = ch.QueueDelete(q.Name, false, false, false)
	require.NoError(t, err)
	require.ErrorIs(t, <-done, errCancelled)
	assert.Equal(t, http.StatusServiceUnavailable, status(), "after broker cancellation with TCP open")

	next, err := DialConsumer(ctx, cfg, q)
	require.NoError(t, err)
	defer next.Close()
	current.Store(next)
	assert.Equal(t, http.StatusServiceUnavailable, status(), "before the replacement subscribes")
	go func() { done <- next.Run(ctx, func(broker.Message) {}) }()
	require.Eventually(t, func() bool { return status() == http.StatusOK }, time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
}

func TestIntegrationConsumerCancelsAnAutomaticallyNamedSubscription(t *testing.T) {
	cfg := requireBroker(t)
	cfg.Name = ""
	c, ch, q := openInput(t, cfg, "it_generated_tag", 1)
	send(t, ch, q, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.Run(ctx, func(m broker.Message) {
		assert.NoError(t, m.Ack())
		cancel()
	}))
	state, err := ch.QueueInspect(q.Name)
	require.NoError(t, err)
	assert.Zero(t, state.Consumers, "after Run and before Close")
}
