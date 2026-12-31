package pipeline

import (
	"net/http"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The definition came before the restart, and only Redis has it. The prices
// that arrive while Redis is down stay in the queue.
func TestIntegrationProcessorRestartsWhileRedisIsDown(t *testing.T) {
	s := newStack(t)
	quotes := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.BidOffer, quotesQueue)
	redis, ch := s.redisProxy(t), s.channel(t, s.app.RabbitMQ.VHost)
	s.defineBefore(t, ch)

	redis.setDown(true)
	after := s.startWith(t, redis.redisEnv(), "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	after.waitForLog(t, "WARN op=store_waiting ")
	s.publish(t, ch, s.book(t, 1), s.book(t, 2), s.book(t, 3))
	waitForUntouched(t, ch, inputQueue, 3)
	after.waitForStatus(t, http.StatusServiceUnavailable)
	redis.setDown(false)

	assert.Len(t, quotes(3), 3)
	after.stop(t, os.Interrupt)
	assert.Contains(t, after.log(), "op=processor_stopped received=3 acked=3 requeued=0 rejected=0 unsettled=0 published=3 ")
}

// defineBefore runs a processor that gets the definition of the instrument and
// stops. Redis has the definition then.
func (s *stack) defineBefore(t *testing.T, ch *amqp.Channel) {
	t.Helper()
	processor := s.start(t, "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	processor.waitForHealth(t)
	s.publish(t, ch, s.definition(t))
	processor.waitForMetric(t, `feed_processor_outcomes_total{outcome="acked"} 1`)
	processor.stop(t, os.Interrupt)
}

// Redis goes away after the start and before the first price. The processor
// has read the definition by then.
func TestIntegrationProcessorKnowsTheDefinitionsAfterItsStart(t *testing.T) {
	s := newStack(t)
	quotes := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.BidOffer, quotesQueue)
	redis, ch := s.redisProxy(t), s.channel(t, s.app.RabbitMQ.VHost)
	s.defineBefore(t, ch)
	after := s.startWith(t, redis.redisEnv(), "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	after.waitForHealth(t)

	redis.setDown(true)
	s.publish(t, ch, s.book(t, 1), s.book(t, 2), s.book(t, 3))

	assert.Len(t, quotes(3), 3)
	after.stop(t, os.Interrupt)
	assert.Contains(t, after.log(), "op=processor_stopped received=3 acked=3 requeued=0 rejected=0 unsettled=0 published=3 ")
}

// waitForUntouched waits until queue holds want messages that no consumer has
// received.
func waitForUntouched(t *testing.T, ch *amqp.Channel, queue string, want int) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		if assert.NoError(c, err) {
			assert.Equal(c, want, q.Messages, "messages ready in %s", queue)
			assert.Zero(c, q.Consumers, "consumers of %s", queue)
		}
	}, arrivalLimit, 10*time.Millisecond)
}

// On the first start nothing has declared the input queue. The broker would
// drop what arrives before that. It also closes the connections here while the
// processor waits for Redis.
func TestIntegrationProcessorStartsForTheFirstTimeWhileRedisIsDown(t *testing.T) {
	s := newStack(t)
	quotes := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.BidOffer, quotesQueue)
	broker, redis := s.proxy(t), s.redisProxy(t)
	redis.setDown(true)
	processor := s.startWith(t, append(broker.env(), redis.redisEnv()...), "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	processor.waitForLog(t, "WARN op=store_waiting ")

	s.publishBook(t, s.channel(t, s.app.RabbitMQ.VHost))
	broker.setDown(true)
	broker.setDown(false)
	redis.setDown(false)

	assert.Len(t, quotes(1), 1)
	processor.stop(t, os.Interrupt)
	assert.Contains(t, processor.log(), "op=processor_stopped received=2 acked=2 requeued=0 rejected=0 unsettled=0 published=1 ")
}
