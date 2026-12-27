package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lateConfirm acks after a delay.
type lateConfirm struct{ done chan struct{} }

func confirmAfter(delay time.Duration) lateConfirm {
	c := lateConfirm{done: make(chan struct{})}
	time.AfterFunc(delay, func() { close(c.done) })
	return c
}

func (c lateConfirm) WaitContext(ctx context.Context) (bool, error) {
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-c.done:
		return true, nil
	}
}

// dueNow returns a closed channel with the messages 1 to count.
func dueNow(count int) <-chan int {
	due := make(chan int, count)
	for seq := 1; seq <= count; seq++ {
		due <- seq
	}
	close(due)
	return due
}

func TestConfirmPublisherHoldsMessagesWhileBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		changes := make(chan amqp.Blocking)
		defer close(changes)
		var sent []int
		p := &confirmPublisher{
			blocked: newGate(changes),
			send: func(seq int) (confirmation, error) {
				sent = append(sent, seq)
				return confirmAfter(0), nil
			},
		}
		changes <- amqp.Blocking{Active: true, Reason: "low on memory"}
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- p.run(t.Context(), dueNow(3)) }()

		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Empty(t, sent)
		assert.True(t, p.blocked.isClosed())

		changes <- amqp.Blocking{Active: false}
		require.NoError(t, <-done)
		assert.Equal(t, []int{1, 2, 3}, sent)
		assert.EqualValues(t, 3, p.confirmed.Load())
		assert.False(t, p.blocked.isClosed())
	})
}

func TestConfirmPublisherSendsAnOverdueMessageOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sent []int
		p := &confirmPublisher{
			blocked: &gate{},
			send: func(seq int) (confirmation, error) {
				sent = append(sent, seq)
				if seq == 1 {
					return confirmAfter(3 * confirmLimit), nil
				}
				return confirmAfter(confirmLimit / 2), nil
			},
		}

		require.NoError(t, p.run(t.Context(), dueNow(2)))

		assert.Equal(t, []int{1, 2}, sent)
		assert.EqualValues(t, 1, p.overdue.Load())
		assert.EqualValues(t, 2, p.confirmed.Load())
	})
}

// nacked is the confirm of a message the broker could not store.
type nacked struct{}

func (nacked) WaitContext(context.Context) (bool, error) { return false, nil }

func TestConfirmPublisherStopsAtANack(t *testing.T) {
	var sent []int
	p := &confirmPublisher{
		blocked: &gate{},
		send: func(seq int) (confirmation, error) {
			sent = append(sent, seq)
			return nacked{}, nil
		},
	}

	assert.EqualError(t, p.run(t.Context(), dueNow(2)), "message 1: not confirmed")
	assert.Equal(t, []int{1}, sent)
	assert.Zero(t, p.confirmed.Load())
}

func TestConfirmPublisherStopsWaitingWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		sent := 0
		p := &confirmPublisher{
			blocked: &gate{},
			send: func(int) (confirmation, error) {
				sent++
				return confirmAfter(0), nil
			},
		}
		p.blocked.set(true)

		assert.ErrorIs(t, p.run(ctx, dueNow(1)), context.DeadlineExceeded)
		assert.Zero(t, sent)
	})
}
