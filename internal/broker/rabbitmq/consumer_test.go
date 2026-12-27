package rabbitmq

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

// fakeInbox delivers what the test puts into deliveries.
type fakeInbox struct {
	deliveries chan amqp.Delivery
	consumeErr error
	autoAck    bool
	cancelled  []string
	cancelErr  error
	// onConsume and onCancel run before the call returns.
	onConsume, onCancel func()
}

func (f *fakeInbox) Consume(_, _ string, autoAck, _, _, _ bool, _ amqp.Table) (<-chan amqp.Delivery, error) {
	f.autoAck = autoAck
	if f.onConsume != nil {
		f.onConsume()
	}
	return f.deliveries, f.consumeErr
}

func (f *fakeInbox) Cancel(consumer string, noWait bool) error {
	if noWait {
		return errors.New("cancel without an answer")
	}
	f.cancelled = append(f.cancelled, consumer)
	if f.onCancel != nil {
		f.onCancel()
	}
	return f.cancelErr
}

// fakeAcknowledger records the answers to the deliveries.
type fakeAcknowledger struct {
	answers []string
}

func (f *fakeAcknowledger) Ack(_ uint64, multiple bool) error {
	if multiple {
		return errors.New("ack of several deliveries")
	}
	f.answers = append(f.answers, "ack")
	return nil
}

func (f *fakeAcknowledger) Nack(_ uint64, multiple, requeue bool) error {
	if multiple {
		return errors.New("nack of several deliveries")
	}
	if requeue {
		f.answers = append(f.answers, "nack requeue")
		return nil
	}
	f.answers = append(f.answers, "nack drop")
	return nil
}

func (f *fakeAcknowledger) Reject(_ uint64, requeue bool) error {
	if requeue {
		f.answers = append(f.answers, "reject requeue")
		return nil
	}
	f.answers = append(f.answers, "reject drop")
	return nil
}

func consumerOn(in *fakeInbox) *Consumer {
	return &Consumer{name: "feed-test", queue: Queue{Name: "q"}, ch: in, down: make(chan *amqp.Error, 1)}
}

func TestConsumerSettlesEachMessageByHand(t *testing.T) {
	in := &fakeInbox{deliveries: make(chan amqp.Delivery, 3)}
	acks := &fakeAcknowledger{}
	for _, body := range []string{"a", "b", "c"} {
		in.deliveries <- amqp.Delivery{Acknowledger: acks, Body: []byte(body), Redelivered: body == "b"}
	}
	ctx, cancel := context.WithCancel(context.Background())
	var got []string
	var again []bool

	err := consumerOn(in).Run(ctx, func(m broker.Message) {
		got = append(got, string(m.Body))
		again = append(again, m.Redelivered)
		switch string(m.Body) {
		case "a":
			assert.NoError(t, m.Ack())
		case "b":
			assert.NoError(t, m.Requeue())
		case "c":
			assert.NoError(t, m.Reject())
			cancel()
		}
	})

	require.NoError(t, err)
	assert.False(t, in.autoAck, "the broker must wait for the answers")
	assert.Equal(t, []string{"a", "b", "c"}, got)
	assert.Equal(t, []bool{false, true, false}, again)
	assert.Equal(t, []string{"ack", "nack requeue", "reject drop"}, acks.answers)
	assert.Equal(t, []string{"feed-test"}, in.cancelled, "a stop tells the broker to send no more")
}

// Deliveries that are ready when ctx ends stay with the broker.
func TestConsumerStopsWithDeliveriesWaiting(t *testing.T) {
	in := &fakeInbox{deliveries: make(chan amqp.Delivery, 100)}
	for range cap(in.deliveries) {
		in.deliveries <- amqp.Delivery{}
	}
	// A select with both cases ready takes the right one half of the time. One
	// run would not tell it from a check of ctx.
	for range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0

		err := consumerOn(in).Run(ctx, func(broker.Message) {
			calls++
			cancel()
		})

		require.NoError(t, err)
		require.Equal(t, 1, calls)
	}
}

// cancelOnDone ends its context when Done is called after armed is set.
type cancelOnDone struct {
	context.Context
	cancel context.CancelFunc
	armed  bool
}

func (c *cancelOnDone) Done() <-chan struct{} {
	if c.armed {
		c.cancel()
	}
	return c.Context.Done()
}

// The context ends between the check of ctx and the select. A second delivery
// or the end of the deliveries is ready by then, and the select takes it half
// of the time.
func TestConsumerStopsWithTheDeliveriesReady(t *testing.T) {
	for _, closed := range []bool{false, true} {
		for range 20 {
			in := &fakeInbox{deliveries: make(chan amqp.Delivery, 2)}
			in.deliveries <- amqp.Delivery{}
			if closed {
				close(in.deliveries)
			} else {
				in.deliveries <- amqp.Delivery{}
			}
			inner, cancel := context.WithCancel(context.Background())
			ctx := &cancelOnDone{Context: inner, cancel: cancel}
			calls := 0

			err := consumerOn(in).Run(ctx, func(broker.Message) {
				calls++
				ctx.armed = true
			})

			require.NoError(t, err, "closed=%t", closed)
			require.Equal(t, 1, calls, "closed=%t", closed)
		}
	}
}

func TestConsumerStopsDuringTheSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	in := &fakeInbox{consumeErr: amqp.ErrClosed, onConsume: cancel}

	assert.NoError(t, consumerOn(in).Run(ctx, func(broker.Message) {}))
}

func TestConsumerStopsOnAClosedChannel(t *testing.T) {
	failed := errors.New("write failed")
	cases := []struct{ cancelErr, want error }{
		{amqp.ErrClosed, nil},
		{failed, failed},
	}
	for _, tt := range cases {
		ctx, cancel := context.WithCancel(context.Background())
		in := &fakeInbox{onConsume: cancel, cancelErr: tt.cancelErr}

		assert.ErrorIs(t, consumerOn(in).Run(ctx, func(broker.Message) {}), tt.want)
	}
}

// slowCloseConn is a TCP connection whose Close releases the calls that wait
// on it and returns 100 ms later.
type slowCloseConn struct {
	net.Conn
	released chan struct{}
	finished atomic.Bool
}

func (c *slowCloseConn) Close() error {
	close(c.released)
	time.Sleep(100 * time.Millisecond)
	c.finished.Store(true)
	return nil
}

// The broker never answers basic.cancel.
func TestConsumerClosesTheSocketOfAStuckStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := &slowCloseConn{released: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		in := &fakeInbox{onConsume: cancel, cancelErr: net.ErrClosed}
		c := consumerOn(in)
		c.raw = raw
		in.onCancel = func() {
			assert.Error(t, c.Health(), "no subscription during the stop")
			select {
			case <-raw.released:
			case <-time.After(time.Minute):
			}
		}
		started := time.Now()

		err := c.Run(ctx, func(broker.Message) {})

		assert.NoError(t, err)
		assert.True(t, raw.finished.Load(), "Run returned before the socket was closed")
		assert.Equal(t, closeTimeout+100*time.Millisecond, time.Since(started))
	})
}

func TestConsumerHealthEndsWithTheSubscription(t *testing.T) {
	in := &fakeInbox{deliveries: make(chan amqp.Delivery, 1)}
	in.deliveries <- amqp.Delivery{}
	close(in.deliveries)
	c := consumerOn(in)
	// The notice belongs to a subscription that ended before.
	cancelled := make(chan string, 1)
	cancelled <- "feed-test"
	c.cancelled = cancelled

	err := c.Run(context.Background(), func(broker.Message) {
		assert.NoError(t, c.Health())
	})

	require.ErrorIs(t, err, errCancelled)
	assert.Error(t, c.Health())
}

func TestConsumerReportsWhyTheSubscriptionEnded(t *testing.T) {
	forced := &amqp.Error{Code: amqp.ConnectionForced, Reason: "node is going down"}
	tests := []struct {
		name string
		end  func(c *Consumer, in *fakeInbox)
		want error
	}{
		{
			name: "connection lost",
			end:  func(c *Consumer, in *fakeInbox) { c.down <- forced; close(in.deliveries) },
			want: forced,
		},
		{
			name: "closed without an error",
			end:  func(c *Consumer, in *fakeInbox) { close(c.down); close(in.deliveries) },
			want: amqp.ErrClosed,
		},
		{
			name: "queue deleted",
			end:  func(_ *Consumer, in *fakeInbox) { close(in.deliveries) },
			want: errCancelled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := &fakeInbox{deliveries: make(chan amqp.Delivery)}
			c := consumerOn(in)
			tt.end(c, in)

			err := c.Run(context.Background(), func(broker.Message) {})

			assert.ErrorIs(t, err, tt.want)
			assert.ErrorContains(t, err, "consume q")
		})
	}
}

func TestConsumerReportsARefusedSubscription(t *testing.T) {
	refused := &amqp.Error{Code: amqp.AccessRefused}

	err := consumerOn(&fakeInbox{consumeErr: refused}).Run(context.Background(), func(broker.Message) {})

	assert.ErrorIs(t, err, refused)
}

func TestDialConsumerFollowsTheContext(t *testing.T) {
	s := newStallServer(t, stallSpec{at: channelOpen})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := DialConsumer(ctx, s.config(), Queue{Name: "q", Exchange: "x", BindingKey: "#", Prefetch: 1})
		done <- err
	}()
	s.waitUntilHeld(t)

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("DialConsumer kept waiting for a silent broker")
	}
}
