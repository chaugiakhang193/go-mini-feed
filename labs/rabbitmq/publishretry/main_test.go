package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failFirst returns a publish that fails n times and then succeeds, and the
// number of its calls.
func failFirst(n int) (publish func() error, calls *int) {
	calls = new(int)
	return func() error {
		*calls++
		if *calls <= n {
			return errors.New("no connection")
		}
		return nil
	}, calls
}

func TestGiveUpStopsAfterItsAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish, calls := failFirst(attempts)

		require.Error(t, giveUp(t.Context(), publish))
		assert.Equal(t, attempts, *calls)
	})
}

func TestGiveUpSucceedsOnItsLastAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish, calls := failFirst(attempts - 1)

		require.NoError(t, giveUp(t.Context(), publish))
		assert.Equal(t, attempts, *calls)
	})
}

func TestKeepTryingWaitsLongerUpToTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publish, calls := failFirst(7)
		start := time.Now()

		require.NoError(t, keepTrying(t.Context(), publish))

		assert.Equal(t, 8, *calls)
		// 25, 50, 100, 200 and three times 400 ms.
		assert.Equal(t, 1575*time.Millisecond, time.Since(start))
	})
}

func TestKeepTryingEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		err := keepTrying(ctx, func() error { return errors.New("no connection") })

		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// waitingNow returns a closed channel with the messages 1 to count.
func waitingNow(count int) <-chan int {
	waiting := make(chan int, count)
	for seq := 1; seq <= count; seq++ {
		waiting <- seq
	}
	close(waiting)
	return waiting
}

func TestPublishAllRecordsTheFailedMessages(t *testing.T) {
	got := publishAll(t.Context(), waitingNow(4), nil, func(seq int) error {
		if seq%2 == 0 {
			return errors.New("no connection")
		}
		return nil
	})

	assert.Equal(t, published{failed: []int{2, 4}}, got)
}

func TestPublishAllCatchesUpWhenNothingIsWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		back := make(chan time.Time, 1)
		back <- time.Now()

		got := publishAll(t.Context(), waitingNow(3), back, func(int) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		})

		assert.Equal(t, 300*time.Millisecond, got.caughtUp)
	})
}

func TestAccount(t *testing.T) {
	// 3 failed but arrived, 4 failed and is gone, 2 arrived twice.
	got := account(6, []int{1, 2, 2, 3, 6}, []int{3, 4}, []int{5})

	assert.Equal(t, totals{arrived: 4, lost: 1, dropped: 1, repeated: 1, balanced: true}, got)
}

func TestAccountReportsAMissingMessage(t *testing.T) {
	assert.False(t, account(3, []int{1}, []int{2}, nil).balanced)
}
