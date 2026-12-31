package pipeline

import (
	"net"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The broker goes away while a quote waits for its confirm, and Ctrl+C comes
// before it is back. The message stays in the queue. The stop is no failure.
func TestIntegrationProcessorStopsWhileTheBrokerIsDown(t *testing.T) {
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

	broker.setDown(true)
	processor.waitForStatus(t, http.StatusServiceUnavailable)
	processor.stop(t, os.Interrupt)

	assert.Contains(t, processor.log(), "op=processor_stopped received=2 acked=1 requeued=0 rejected=0 unsettled=1 published=0 ")
	assert.NotContains(t, processor.log(), "op=processor_failed")
	left := s.drain(t, ch, inputQueue, 1)
	require.Len(t, left, 1, "messages in the input queue")
	assert.Equal(t, string(book), string(left[0]))
}

// silentServer accepts one connection and never answers. connected is closed
// then.
func silentServer(t *testing.T) (addr *net.TCPAddr, connected <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	accepted, end, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		<-end
	}()
	t.Cleanup(func() {
		close(end)
		listener.Close()
		<-done
	})
	return listener.Addr().(*net.TCPAddr), accepted
}

// Every case holds a program at one step of its start-up. Ctrl+C there ends it
// with status 0 as well.
func TestIntegrationProgramsStopDuringTheStartUp(t *testing.T) {
	silentBroker := func(t *testing.T, _ *stack) ([]string, <-chan struct{}) {
		addr, connected := silentServer(t)
		return []string{"RABBITMQ_HOST=" + addr.IP.String(), "RABBITMQ_PORT=" + strconv.Itoa(addr.Port)}, connected
	}
	silentRedis := func(t *testing.T, _ *stack) ([]string, <-chan struct{}) {
		addr, connected := silentServer(t)
		return []string{"REDIS_ADDR=" + addr.String()}, connected
	}
	// The broker takes the connection and stops answering when the program
	// first sends the text.
	silentAt := func(text func(*stack) string) func(*testing.T, *stack) ([]string, <-chan struct{}) {
		return func(t *testing.T, s *stack) ([]string, <-chan struct{}) {
			p := s.proxy(t)
			return p.env(), p.muteAt(text(s))
		}
	}
	tests := []struct {
		name    string
		program string
		hold    func(*testing.T, *stack) (env []string, held <-chan struct{})
	}{
		{"gateway connects", "feed-gateway", silentBroker},
		{"gateway connects to a replica", "feed-gateway", silentAt(func(s *stack) string { return s.app.Multiplexer.Replicas[0].VHost })},
		{"gateway declares an exchange", "feed-gateway", silentAt(func(s *stack) string { return s.app.RabbitMQ.Exchanges.Raw })},
		{"processor connects", "feed-processor", silentBroker},
		{"processor declares an exchange", "feed-processor", silentAt(func(s *stack) string { return s.app.RabbitMQ.Exchanges.Matched })},
		{"processor declares its queue", "feed-processor", silentAt(func(*stack) string { return inputQueue })},
		{"processor waits for Redis", "feed-processor", silentRedis},
		{"consumer connects", "feed-consumer", silentBroker},
		{"consumer connects to Redis", "feed-consumer", silentRedis},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newStack(t)
			env, held := tt.hold(t, s)
			args := []string{"-config", s.appFile}
			if tt.program == "feed-gateway" {
				args = append(args, "-multicast", s.groupFile, "-http", "127.0.0.1:0")
			}
			if tt.program == "feed-processor" {
				args = append(args, "-http", "127.0.0.1:0")
			}
			p := s.startWith(t, env, tt.program, args...)
			select {
			case <-held:
			case <-p.exited:
				require.FailNow(t, p.name+" ended early")
			case <-time.After(startLimit):
				require.FailNow(t, p.name+" does not get to the step")
			}

			p.stop(t, os.Interrupt)

			assert.Contains(t, p.log(), "_stopped phase=start")
			assert.NotContains(t, p.log(), "_failed ")
		})
	}
}
