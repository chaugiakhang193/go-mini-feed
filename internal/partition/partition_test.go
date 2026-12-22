package partition

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// item is a numbered message of one key.
type item struct {
	key string
	seq int
}

// handled is an item with the partition that handled it.
type handled struct {
	item
	partition int
}

// Every key stays on one partition and its items are handled in the order
// they were offered. The random waits let the partitions overtake each other.
func TestPoolKeepsTheOrderOfEachKey(t *testing.T) {
	const keys, perKey = 20, 200
	var mu sync.Mutex
	var log []handled
	p := New(16, keys*perKey, func(partition int) func(item) {
		return func(it item) {
			if rand.IntN(20) == 0 {
				time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
			}
			mu.Lock()
			defer mu.Unlock()
			log = append(log, handled{it, partition})
		}
	})

	for seq := range perKey {
		for k := range keys {
			key := fmt.Sprintf("XX000000%03d", k)
			require.True(t, p.Offer([]byte(key), item{key, seq}))
		}
	}
	p.Close()

	require.Len(t, log, keys*perKey)
	next := make(map[string]int)
	home := make(map[string]int)
	used := make(map[int]bool)
	for _, h := range log {
		require.Equal(t, next[h.key], h.seq, "key %s is out of order", h.key)
		next[h.key]++
		if first, ok := home[h.key]; ok {
			require.Equal(t, first, h.partition, "key %s moved to another partition", h.key)
		}
		home[h.key] = h.partition
		used[h.partition] = true
	}
	assert.Greater(t, len(used), 1, "one partition did all the work")
}

// A partition that is stuck holds up its own keys only.
func TestPoolRunsPartitionsInParallel(t *testing.T) {
	slow, fast := []byte("a"), []byte("b")
	require.NotEqual(t, Index(slow, 4), Index(fast, 4), "the test needs keys of two partitions")
	release := make(chan struct{})
	done := make(chan struct{})
	p := New(4, 1, func(int) func(string) {
		return func(key string) {
			if key == "a" {
				<-release
				return
			}
			close(done)
		}
	})

	require.True(t, p.Offer(slow, "a"))
	require.True(t, p.Offer(fast, "b"))

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("the second partition waited for the first")
	}
	close(release)
	p.Close()
}

func TestOfferRefusesAnItemWhenThePartitionIsFull(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var got []int
	p := New(1, 2, func(int) func(int) {
		return func(n int) {
			if n == 1 {
				close(started)
				<-release
			}
			got = append(got, n)
		}
	})
	require.True(t, p.Offer(nil, 1))
	<-started // the worker holds 1 and the queue is empty
	require.True(t, p.Offer(nil, 2))
	require.True(t, p.Offer(nil, 3))

	refused := !p.Offer(nil, 4)

	close(release)
	p.Close()
	assert.True(t, refused)
	assert.Equal(t, []int{1, 2, 3}, got, "Close waits for the queued items")
}

// Each partition has its own handler. The counters below have no lock, and
// the race detector reports a handler that runs on two goroutines.
func TestEachPartitionHasItsOwnState(t *testing.T) {
	counts := make([]map[string]int, 8)
	p := New(len(counts), 1000, func(partition int) func(string) {
		counts[partition] = make(map[string]int)
		return func(key string) { counts[partition][key]++ }
	})
	for range 50 {
		for k := range 20 {
			key := fmt.Sprintf("K%d", k)
			require.True(t, p.Offer([]byte(key), key))
		}
	}
	p.Close()

	total := 0
	for _, c := range counts {
		for key, n := range c {
			assert.Equal(t, 50, n, key)
			total++
		}
	}
	assert.Equal(t, 20, total, "a key was counted on two partitions")
}

// The expected hashes are the published FNV-1a test vectors.
func TestIndexIsFNV1a(t *testing.T) {
	tests := []struct {
		key  string
		hash uint32
	}{
		{"", 0x811c9dc5},
		{"a", 0xe40c292c},
		{"foobar", 0xbf9cf968},
	}
	for _, tt := range tests {
		assert.Equal(t, int(tt.hash%16), Index([]byte(tt.key), 16), "key %q", tt.key)
		assert.Equal(t, int(tt.hash%7), Index([]byte(tt.key), 7), "key %q", tt.key)
	}
}

func TestIndexDoesNotAllocate(t *testing.T) {
	key := []byte("XX000000AAA9")

	assert.Zero(t, testing.AllocsPerRun(100, func() { Index(key, 16) }))
}

func TestNewRejectsSizesThatCannotWork(t *testing.T) {
	start := func(int) func(int) { return func(int) {} }
	assert.Panics(t, func() { New(0, 1, start) })
	assert.Panics(t, func() { New(1, -1, start) })
}
