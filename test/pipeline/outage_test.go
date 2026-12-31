package pipeline

import (
	"net/http"
	"os"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/sim"
)

// The broker takes the quote and its confirm never arrives. The processor
// cannot know that the quote is safe, and the message it came from has to stay
// in the queue. The stop makes the outcome final. By then the processor has
// answered every message it is going to answer.
func TestIntegrationProcessorAcksNothingWithoutAConfirm(t *testing.T) {
	s := newStack(t)
	quotes := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.BidOffer, quotesQueue)
	broker := s.proxy(t)
	processor := s.startWith(t, broker.env(), "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	processor.waitForHealth(t)
	// The processor opens the connection it publishes on before the one it
	// consumes from.
	broker.mute(t, 0)

	ch := s.channel(t, s.app.RabbitMQ.VHost)
	book := s.publishBook(t, ch)
	require.Len(t, quotes(1), 1)
	processor.stop(t, os.Interrupt)

	assert.Contains(t, processor.log(), "op=processor_stopped received=2 acked=1 requeued=0 rejected=0 unsettled=1 published=0 ")
	left := s.drain(t, ch, inputQueue, 1)
	require.Len(t, left, 1, "messages in the input queue")
	assert.Equal(t, string(book), string(left[0]))
}

// publishBook puts a definition and a book into the raw exchange and returns the
// book. The processor makes one quote of the two.
func (s *stack) publishBook(t *testing.T, ch *amqp.Channel) []byte {
	t.Helper()
	book := s.book(t, 1)
	s.publish(t, ch, s.definition(t), book)
	return book
}

// definition returns the packet that defines the instrument of the test.
func (s *stack) definition(t *testing.T) []byte {
	t.Helper()
	body, err := sim.SecurityDefinition(sim.Header{Seq: 1, SendingTime: time.Now()}, s.instrument)
	require.NoError(t, err)
	return body
}

// book returns a packet with an order book of the instrument.
func (s *stack) book(t *testing.T, seq int) []byte {
	t.Helper()
	now, in := time.Now(), s.instrument
	body, err := sim.OrderBook(sim.Header{Seq: seq, SendingTime: now}, in.SecurityID, now,
		[]sim.Level{{Price: in.Low, Size: 100}}, []sim.Level{{Price: in.High, Size: 100}})
	require.NoError(t, err)
	return body
}

// publish puts the packets into the raw exchange.
func (s *stack) publish(t *testing.T, ch *amqp.Channel, packets ...[]byte) {
	t.Helper()
	for _, body := range packets {
		require.NoError(t, ch.PublishWithContext(t.Context(), s.app.RabbitMQ.Exchanges.Raw, "all", false, false, amqp.Publishing{Body: body}))
	}
}

func TestIntegrationGatewayHealthFollowsTheBroker(t *testing.T) {
	s := newStack(t)
	requireMulticast(t, s.env)
	raw := s.tap(t, s.app.RabbitMQ.VHost, s.app.RabbitMQ.Exchanges.Raw, inputQueue)
	broker := s.proxy(t)
	gateway := s.startWith(t, broker.env(), "feed-gateway", "-config", s.appFile, "-multicast", s.groupFile, "-http", "127.0.0.1:0")
	for _, g := range s.groups.Groups {
		gateway.waitForLog(t, "op=read_buffer group="+g.Name+" ")
	}
	gateway.waitForHealth(t)
	s.sendOneTick(t)
	gateway.waitForMetric(t, "feed_gateway_published_total 3")

	broker.setDown(true)
	gateway.waitForStatus(t, http.StatusServiceUnavailable)

	// The gateway connects again when it has something to publish.
	s.sendOneTick(t)
	broker.setDown(false)
	gateway.waitForHealth(t)

	assert.Len(t, raw(6), 6, "the tick before the outage and the one during it")
	gateway.stop(t, syscall.SIGTERM)
	assert.Contains(t, gateway.log(), " published=6 unpublished=0 ")
}

func TestIntegrationProcessorHealthFollowsTheBroker(t *testing.T) {
	s := newStack(t)
	broker := s.proxy(t)
	processor := s.startWith(t, broker.env(), "feed-processor", "-config", s.appFile, "-http", "127.0.0.1:0")
	processor.waitForHealth(t)

	broker.setDown(true)
	processor.waitForStatus(t, http.StatusServiceUnavailable)

	// The processor connects again without a message to handle.
	broker.setDown(false)
	processor.waitForHealth(t)

	s.publish(t, s.channel(t, s.app.RabbitMQ.VHost), s.definition(t))
	processor.waitForMetric(t, `feed_processor_outcomes_total{outcome="acked"} 1`)
	processor.stop(t, syscall.SIGTERM)
}

// Ctrl+C sends SIGINT. Containers and service managers send SIGTERM.
func TestIntegrationConsumerStopsOnSIGTERM(t *testing.T) {
	s := newStack(t)
	consumer := s.start(t, "feed-consumer", "-config", s.appFile, "-board", boardKey, "-channel", redisChannel)
	consumer.waitForLog(t, "op=consumer_connected")

	consumer.stop(t, syscall.SIGTERM)

	assert.Contains(t, consumer.log(), "op=consumer_stopped relayed=0 copies=0 rejected=0 unsettled=0")
}
