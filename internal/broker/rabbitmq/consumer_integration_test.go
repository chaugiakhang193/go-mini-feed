package rabbitmq

import (
	"context"
	"fmt"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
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
	assert.NoError(t, again.Health())
	require.NoError(t, again.Run(ctx, func(m broker.Message) {
		assert.True(t, m.Redelivered)
		assert.NoError(t, m.Ack())
		cancel()
	}))
	assert.NoError(t, again.Close())
}
