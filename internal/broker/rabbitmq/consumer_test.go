package rabbitmq

import (
	"context"
	"errors"
	"testing"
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
}

func (f *fakeInbox) Consume(_, _ string, autoAck, _, _, _ bool, _ amqp.Table) (<-chan amqp.Delivery, error) {
	f.autoAck = autoAck
	return f.deliveries, f.consumeErr
}

func (f *fakeInbox) Cancel(consumer string, _ bool) error {
	f.cancelled = append(f.cancelled, consumer)
	return nil
}

// fakeAcknowledger records the answers to the deliveries.
type fakeAcknowledger struct {
	answers []string
}

func (f *fakeAcknowledger) Ack(uint64, bool) error {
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
