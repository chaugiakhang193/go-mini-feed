// Package partition runs work in parallel across keys and in order within a
// key. A Pool has a fixed number of partitions, each with one bounded queue
// and one goroutine. A key always maps to the same partition.
package partition

import (
	"fmt"
	"hash/fnv"
	"sync"
)

// Pool hands items to its partitions. One goroutine calls Offer and Close.
type Pool[T any] struct {
	queues  []chan T
	workers sync.WaitGroup
}

// New starts count partitions whose queues hold buffer items each. It calls
// start once per partition, and the function start returns handles the items
// of that partition one at a time. State that function keeps for its keys
// needs no lock, since no other goroutine sees those keys. New panics when
// count is not positive or buffer is negative.
func New[T any](count, buffer int, start func(partition int) func(T)) *Pool[T] {
	if count < 1 || buffer < 0 {
		panic(fmt.Sprintf("partition: count %d and buffer %d are out of range", count, buffer))
	}
	p := &Pool[T]{queues: make([]chan T, count)}
	for i := range p.queues {
		queue := make(chan T, buffer)
		handle := start(i)
		p.queues[i] = queue
		p.workers.Go(func() {
			for item := range queue {
				handle(item)
			}
		})
	}
	return p
}

// Offer queues item on the partition of key. It never waits. It returns false
// when the queue of the partition is full, and the caller keeps the item.
//
// A caller that offers the item again later breaks the order of its key. An
// item with the same key may have been queued in between.
func (p *Pool[T]) Offer(key []byte, item T) bool {
	select {
	case p.queues[Index(key, len(p.queues))] <- item:
		return true
	default:
		return false
	}
}

// Close waits until every queued item has been handled and ends the
// goroutines. Offer must not be called after Close.
func (p *Pool[T]) Close() {
	for _, queue := range p.queues {
		close(queue)
	}
	p.workers.Wait()
}

// Index returns the partition of key among count, the 32-bit FNV-1a hash of
// key modulo count. Changing count moves keys to other partitions.
func Index(key []byte, count int) int {
	h := fnv.New32a()
	h.Write(key)
	return int(h.Sum32() % uint32(count))
}
