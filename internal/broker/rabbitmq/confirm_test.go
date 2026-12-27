package rabbitmq

import (
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

// confirmingSession is a session whose broker answers publish number n of the
// session (from 1) with answer(n).
type confirmingSession struct {
	*session
	ch       *fakeChannel
	conn     *fakeConn
	confirms chan amqp.Confirmation
	returns  chan amqp.Return
	down     chan *amqp.Error
	closed   bool
}

func confirming(answer func(s *confirmingSession, n int)) *confirmingSession {
	s := &confirmingSession{
		ch: &fakeChannel{}, conn: &fakeConn{},
		confirms: make(chan amqp.Confirmation, maxUnconfirmed),
		returns:  make(chan amqp.Return, maxUnconfirmed),
		down:     make(chan *amqp.Error, 1),
	}
	s.session = &session{
		conn: s.conn, ch: s.ch,
		receipts: receipts{confirms: s.confirms, returns: s.returns, down: s.down},
		isClosed: func() bool { return s.closed },
	}
	s.ch.onPublish = func() { answer(s, len(s.ch.publishes)) }
	return s
}

func (s *confirmingSession) ack(int)  { s.confirms <- amqp.Confirmation{Ack: true} }
func (s *confirmingSession) nack(int) { s.confirms <- amqp.Confirmation{} }

// lose ends the session the way the library does, with err as the reason.
func (s *confirmingSession) lose(err *amqp.Error) {
	s.closed = true
	if err != nil {
		s.down <- err
	}
	close(s.down)
	close(s.confirms)
	close(s.returns)
}

func (s *confirmingSession) bodies() []string {
	var all []string
	for _, p := range s.ch.publishes {
		all = append(all, string(p.msg.Body))
	}
	return all
}

var ackAll = (*confirmingSession).ack

// confirmingClient starts on the first session and gets the next one at every
// reconnection.
func confirmingClient(sessions ...*confirmingSession) (*Client, *fakeWait) {
	w := &fakeWait{}
	c := &Client{wait: w.wait, vhost: "/lab", confirm: true, mandatory: true}
	c.use(sessions[0].session)
	rest := sessions[1:]
	c.dial = func(context.Context) (*session, error) {
		if len(rest) == 0 {
			return nil, &amqp.Error{Code: amqp.AccessRefused, Reason: "no more sessions in this test", Server: true}
		}
		s := rest[0]
		rest = rest[1:]
		return s.session, nil
	}
	return c, w
}

func publishAll(t *testing.T, c *Client, bodies ...string) {
	t.Helper()
	for _, body := range bodies {
		require.NoError(t, c.Publish(context.Background(), broker.Envelope{Exchange: "ex", RoutingKey: "k", Body: []byte(body)}))
	}
}

func TestSyncReturnsWhenEverythingIsConfirmed(t *testing.T) {
	s := confirming(ackAll)
	c, _ := confirmingClient(s)
	publishAll(t, c, "m1", "m2")
	assert.Len(t, c.unconfirmed, 2)

	require.NoError(t, c.Sync(context.Background()))

	assert.Empty(t, c.unconfirmed)
	assert.Equal(t, amqp.Persistent, s.ch.publishes[0].msg.DeliveryMode)
	assert.True(t, s.ch.publishes[0].mandatory)
	require.NoError(t, c.Sync(context.Background()), "nothing to wait for")
}

func TestSyncWithoutConfirmsDoesNotReconnect(t *testing.T) {
	s := confirming(ackAll)
	s.lose(amqp.ErrClosed)
	waits := 0
	c := &Client{wait: func(context.Context, time.Duration) error {
		waits++
		return context.DeadlineExceeded
	}}
	c.use(s.session)

	ctx, cancel := context.WithCancel(context.Background())
	assert.NoError(t, c.Sync(ctx))
	assert.Zero(t, waits)
	assert.Same(t, s.session, c.sess)

	cancel()
	assert.ErrorIs(t, c.Sync(ctx), context.Canceled)
	require.NoError(t, c.Close())
	assert.ErrorIs(t, c.Sync(ctx), amqp.ErrClosed)
}

func TestSyncWaitsForTheLastConfirm(t *testing.T) {
	s := confirming(func(s *confirmingSession, n int) {
		if n < 3 {
			s.ack(n)
		}
	})
	c, _ := confirmingClient(s)
	publishAll(t, c, "m1", "m2", "m3")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	assert.ErrorIs(t, c.Sync(ctx), context.DeadlineExceeded)
	assert.Len(t, c.unconfirmed, 1, "m3 waits for the next Sync")

	s.ack(3)
	assert.NoError(t, c.Sync(context.Background()))
}

// The broker confirms m1 and dies. The client cannot know whether m2 and m3
// got through and sends both again.
func TestSyncResendsTheUnconfirmedMessagesInOrder(t *testing.T) {
	first := confirming(func(s *confirmingSession, n int) {
		if n == 1 {
			s.ack(n)
		}
	})
	second := confirming(ackAll)
	c, w := confirmingClient(first, second)
	require.NoError(t, c.DeclareExchange(context.Background(), "ex"))
	publishAll(t, c, "m1", "m2", "m3")
	first.lose(nil)

	require.NoError(t, c.Sync(context.Background()))

	assert.Equal(t, []string{"m2", "m3"}, second.bodies())
	assert.Len(t, second.ch.declares, 1, "the exchange comes before the messages")
	assert.Equal(t, 1, first.conn.closes)
	assert.Len(t, w.waits, 1)
	assert.Empty(t, c.unconfirmed)
}

// An exchange can be gone after a reconnection. A message to a missing exchange
// closes the channel.
func TestSyncDeclaresTheExchangesBeforeItResends(t *testing.T) {
	first, second := confirming(func(*confirmingSession, int) {}), confirming(nil)
	declared := 0
	second.ch.onPublish = func() {
		declared = len(second.ch.declares)
		second.ack(0)
	}
	c, _ := confirmingClient(first, second)
	require.NoError(t, c.DeclareExchange(context.Background(), "ex"))
	publishAll(t, c, "m1")
	first.lose(nil)

	require.NoError(t, c.Sync(context.Background()))

	assert.Equal(t, []string{"m1"}, second.bodies())
	assert.Equal(t, 1, declared, "exchanges declared when m1 was sent again")
}

// The second connection breaks while the messages are sent again. The third
// gets all of them.
func TestSyncStartsOverWhenAResendFails(t *testing.T) {
	first, second, third := confirming(func(*confirmingSession, int) {}), confirming(func(*confirmingSession, int) {}), confirming(ackAll)
	second.ch.publishErr = amqp.ErrClosed
	c, _ := confirmingClient(first, second, third)
	publishAll(t, c, "m1", "m2")
	first.lose(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, c.Sync(ctx))

	assert.Equal(t, 1, second.conn.closes, "the connection whose resend failed is closed")
	assert.Equal(t, []string{"m1", "m2"}, third.bodies())
}

func TestSyncResendsAMessageTheBrokerCouldNotStore(t *testing.T) {
	first := confirming(func(s *confirmingSession, n int) {
		if n == 2 {
			s.nack(n)
		} else {
			s.ack(n)
		}
	})
	second := confirming(ackAll)
	c, _ := confirmingClient(first, second)
	publishAll(t, c, "m1", "m2", "m3")

	require.NoError(t, c.Sync(context.Background()))

	assert.Equal(t, []string{"m2", "m3"}, second.bodies())
}

type cancelOnReturn struct {
	io.Writer
	cancel context.CancelFunc
}

func (w cancelOnReturn) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "op=message_unroutable ") {
		w.cancel()
	}
	return w.Writer.Write(p)
}

func TestSyncReplaysAfterTakingANackDuringCancellation(t *testing.T) {
	first := confirming(func(s *confirmingSession, n int) {
		if n == 1 {
			s.nack(n)
			return
		}
		s.returns <- amqp.Return{Exchange: "ex", RoutingKey: "missing"}
		s.ack(n)
	})
	second := confirming(ackAll)
	c, _ := confirmingClient(first, second)
	publishAll(t, c, "m1", "m2")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := log.Writer()
	log.SetOutput(cancelOnReturn{Writer: writer, cancel: cancel})
	t.Cleanup(func() { log.SetOutput(writer) })

	require.ErrorIs(t, c.Sync(ctx), context.Canceled)
	// The ACK still in the old session belongs to m2.
	first.lose(nil)
	require.NoError(t, c.Sync(context.Background()))
	require.Equal(t, []string{"m1", "m2"}, second.bodies())
}

func TestPublishCountsBufferedReturnsWhenItDiscardsASession(t *testing.T) {
	first := confirming(ackAll)
	second := confirming(ackAll)
	c, _ := confirmingClient(first, second)
	publishAll(t, c, "m1")
	first.returns <- amqp.Return{Exchange: "ex", RoutingKey: "missing"}
	first.ch.publishErr = errors.New("write failed")

	publishAll(t, c, "m2")
	require.NoError(t, c.Sync(context.Background()))
	require.NoError(t, c.Close())
	assert.Equal(t, []string{"m1", "m2"}, second.bodies())
	assert.Equal(t, uint64(1), c.Returned())
}

func TestPublishRetiresTheConfirmStreamAfterACanceledWrite(t *testing.T) {
	first, second := confirming(func(*confirmingSession, int) {}), confirming(ackAll)
	c, _ := confirmingClient(first, second)
	publishAll(t, c, "m1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first.ch.onPublish = cancel
	first.ch.publishErr = errors.New("write failed")
	require.ErrorIs(t, c.Publish(ctx, broker.Envelope{Body: []byte("m2")}), context.Canceled)
	require.Nil(t, c.sess)
	assert.Empty(t, second.bodies(), "a canceled call does not reconnect")
	require.NoError(t, c.Sync(context.Background()))
	assert.Equal(t, []string{"m1"}, second.bodies())
}

// A publish to an exchange that does not exist closes the channel. Sending it
// again closes the next one.
func TestSyncGivesUpAMessageTheBrokerRefusesTwice(t *testing.T) {
	notFound := func(s *confirmingSession, _ int) {
		s.lose(&amqp.Error{Code: amqp.NotFound, Reason: "NOT_FOUND - no exchange 'ex'", Server: true})
	}
	third := confirming(ackAll)
	c, _ := confirmingClient(confirming(notFound), confirming(notFound), third)
	publishAll(t, c, "m1")

	err := c.Sync(context.Background())

	assert.ErrorContains(t, err, "give up 1 unconfirmed messages")
	assert.ErrorContains(t, err, "no exchange 'ex'")
	publishAll(t, c, "m2")
	require.NoError(t, c.Sync(context.Background()))
	assert.Equal(t, []string{"m2"}, third.bodies())
}

// Only a refusal counts toward giving up. The message is sent on every new
// connection until the broker confirms it.
func TestSyncKeepsAMessageAcrossLostConnections(t *testing.T) {
	lost := func(s *confirmingSession, _ int) { s.lose(nil) }
	forced := func(s *confirmingSession, _ int) {
		s.lose(&amqp.Error{Code: amqp.ConnectionForced, Reason: "broker forced connection closure"})
	}
	last := confirming(ackAll)
	c, _ := confirmingClient(confirming(lost), confirming(forced), confirming(lost), last)
	publishAll(t, c, "m1")

	require.NoError(t, c.Sync(context.Background()))

	assert.Equal(t, []string{"m1"}, last.bodies())
}

func TestSyncReopensALostConnectionWithNothingUnconfirmed(t *testing.T) {
	first, second := confirming(ackAll), confirming(ackAll)
	c, _ := confirmingClient(first, second)
	require.NoError(t, c.Health())
	first.lose(nil)
	assert.Error(t, c.Health())

	require.NoError(t, c.Sync(context.Background()))

	assert.NoError(t, c.Health())
	assert.Same(t, second.session, c.sess)
}

func TestPublishSyncsWhenTooManyAreUnconfirmed(t *testing.T) {
	c, _ := confirmingClient(confirming(ackAll))

	for range maxUnconfirmed + 1 {
		publishAll(t, c, "m")
	}

	assert.Len(t, c.unconfirmed, 1)
}

func TestReturnedCountsMessagesWithoutAQueue(t *testing.T) {
	c, _ := confirmingClient(confirming(func(s *confirmingSession, n int) {
		s.returns <- amqp.Return{ReplyCode: amqp.NoRoute, ReplyText: "NO_ROUTE", Exchange: "ex", RoutingKey: "k"}
		s.ack(n)
	}))
	publishAll(t, c, "m1", "m2")

	require.NoError(t, c.Sync(context.Background()), "the broker confirms what it drops")

	assert.Equal(t, uint64(2), c.Returned())
}

func TestHealthReportsABlockedBroker(t *testing.T) {
	s := confirming(ackAll)
	c, _ := confirmingClient(s)
	changes := make(chan amqp.Blocking)
	go s.watchBlocked("/lab", changes)

	changes <- amqp.Blocking{Active: true, Reason: "low on memory"}
	require.Eventually(t, func() bool { return c.Health() != nil }, time.Second, time.Millisecond)
	changes <- amqp.Blocking{}
	require.Eventually(t, func() bool { return c.Health() == nil }, time.Second, time.Millisecond)
	close(changes)
}

func TestSyncWithoutConfirmsHasNothingToWaitFor(t *testing.T) {
	c := clientOn(&fakeChannel{}, &fakeConn{})
	publishAll(t, c, "m1")

	assert.NoError(t, c.Sync(context.Background()))
	require.NoError(t, c.Close())
	assert.ErrorIs(t, c.Sync(context.Background()), amqp.ErrClosed)
}

func TestReceiptsHaveRoomForEveryUnconfirmedMessage(t *testing.T) {
	cfg := newStallServer(t, stallSpec{held: 1}).config()
	cfg.Confirm = true
	c, err := Dial(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	assert.Equal(t, maxUnconfirmed, cap(c.sess.confirms))
	assert.Equal(t, maxUnconfirmed, cap(c.sess.returns))
}
