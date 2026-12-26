package main

import (
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOutOfOrder(t *testing.T) {
	tests := []struct {
		name string
		seqs []int
		want int
	}{
		{"empty", nil, 0},
		{"in order with a gap", []int{1, 2, 5}, 0},
		{"one late", []int{1, 3, 2, 4}, 1},
		{"two behind one", []int{3, 1, 2, 4}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, outOfOrder(tt.seqs))
		})
	}
}

// blocked returns a publish function that waits for release and a function
// that returns what was published so far.
func blocked() (publish func(int), release func(), published func() []int) {
	gate := make(chan struct{})
	var mu sync.Mutex
	var seqs []int
	publish = func(seq int) {
		<-gate
		mu.Lock()
		defer mu.Unlock()
		seqs = append(seqs, seq)
	}
	published = func() []int {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seqs)
	}
	return publish, func() { close(gate) }, published
}

func TestPoolDropsWhenItIsFull(t *testing.T) {
	publish, release, published := blocked()
	p := newPool(2, publish)

	assert.True(t, p.Send(1))
	assert.True(t, p.Send(2))
	assert.False(t, p.Send(3))
	release()
	p.Close()

	assert.ElementsMatch(t, []int{1, 2}, published())
}

func TestSequentialKeepsTheOrder(t *testing.T) {
	publish, release, published := blocked()
	s := newSequential(100, publish)

	for seq := 1; seq <= 100; seq++ {
		assert.True(t, s.Send(seq))
	}
	release()
	s.Close()

	want := make([]int, 100)
	for i := range want {
		want[i] = i + 1
	}
	assert.Equal(t, want, published())
}
