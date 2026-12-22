// Package multiplexer publishes to a primary broker and copies every message
// the primary accepted to replica brokers.
//
// The primary is published to on the caller's goroutine, and its errors reach
// the caller. Each replica has a bounded queue and one goroutine that publishes
// from it in order. A replica that is slow or down never holds up the primary.
// Its queue fills up and the messages that do not fit are dropped and counted.
// A circuit breaker per replica stops the publishes to a replica that keeps
// failing and tries again after a cooldown. A replica may miss messages. The
// messages it gets keep the order of the primary.
package multiplexer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

const (
	// breakerThreshold is the number of failed publishes in a row that opens
	// the breaker of a replica.
	breakerThreshold = 5
	// breakerCooldown is how long an open breaker skips the replica before it
	// lets one publish through.
	breakerCooldown = 5 * time.Second
	// defaultPublishTimeout bounds one publish or declaration on a replica
	// when Config.PublishTimeout is zero.
	defaultPublishTimeout = 1 * time.Second
	// replicaDrainTimeout bounds how long Close waits for the replica queues
	// to empty.
	replicaDrainTimeout = 2 * time.Second
)

// ErrClosed is returned by Publish after Close.
var ErrClosed = errors.New("multiplexer: closed")

// Replica is one replica broker. Name appears in the log lines of the replica.
type Replica struct {
	Name   string
	Broker broker.Broker
}

// Config sets the queue and the publish timeout of every replica.
type Config struct {
	// QueueSize is the capacity of the queue of each replica. It must be
	// positive.
	QueueSize int
	// PublishTimeout bounds one publish or declaration on a replica. Zero
	// means one second.
	PublishTimeout time.Duration
}

// ReplicaStats counts what happened to the messages queued for one replica.
// Sent went through. Dropped did not fit in the queue, or were still queued
// when Close gave up on the drain. Skipped were taken from the queue by the
// worker while the breaker was open. Failed got an error from the replica.
type ReplicaStats struct {
	Name    string
	Sent    uint64
	Dropped uint64
	Skipped uint64
	Failed  uint64
}

// Multiplexer is a broker.Broker that writes to a primary and copies to
// replicas.
type Multiplexer struct {
	primary        broker.Broker
	replicas       []*replica
	publishTimeout time.Duration
	closed         atomic.Bool
	closeOnce      sync.Once
	stopWorkers    context.CancelFunc
	workers        sync.WaitGroup
}

var _ broker.Broker = (*Multiplexer)(nil)

// replica is the state of one replica. Only its worker goroutine calls the
// broker, the breaker and the declared map. A rabbitmq.Client is not safe for
// concurrent use. The counters are read by Stats from other goroutines.
type replica struct {
	name     string
	broker   broker.Broker
	queue    chan broker.Envelope
	breaker  *breaker
	declared map[string]bool

	sent    atomic.Uint64
	dropped atomic.Uint64
	skipped atomic.Uint64
	failed  atomic.Uint64
}

// New returns a Multiplexer over primary and replicas and starts one worker
// goroutine per replica. It panics when cfg.QueueSize is not positive.
func New(primary broker.Broker, replicas []Replica, cfg Config) *Multiplexer {
	return newWithClock(primary, replicas, cfg, time.Now)
}

// newWithClock is New with the clock of the breakers. Tests pass a fake one.
func newWithClock(primary broker.Broker, replicas []Replica, cfg Config, now func() time.Time) *Multiplexer {
	if cfg.QueueSize <= 0 {
		panic(fmt.Sprintf("multiplexer: queue size %d is not positive", cfg.QueueSize))
	}
	timeout := cfg.PublishTimeout
	if timeout == 0 {
		timeout = defaultPublishTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Multiplexer{primary: primary, publishTimeout: timeout, stopWorkers: cancel}
	for _, r := range replicas {
		rep := &replica{
			name:     r.Name,
			broker:   r.Broker,
			queue:    make(chan broker.Envelope, cfg.QueueSize),
			breaker:  newBreaker(breakerThreshold, breakerCooldown, now),
			declared: make(map[string]bool),
		}
		m.replicas = append(m.replicas, rep)
		m.workers.Go(func() { m.run(ctx, rep) })
	}
	return m
}

// DeclareExchange declares the exchange on the primary. The replicas declare
// it from their own goroutine before their first publish to it.
func (m *Multiplexer) DeclareExchange(ctx context.Context, name string) error {
	return m.primary.DeclareExchange(ctx, name)
}

// Publish publishes e to the primary and returns its error. When the primary
// accepted e, Publish queues e for every replica without waiting. A full
// queue drops e for that replica. The replicas keep e.Body after Publish
// returns.
func (m *Multiplexer) Publish(ctx context.Context, e broker.Envelope) error {
	if m.closed.Load() {
		return ErrClosed
	}
	if err := m.primary.Publish(ctx, e); err != nil {
		return err
	}
	for _, r := range m.replicas {
		select {
		case r.queue <- e:
		default:
			r.dropped.Add(1)
		}
	}
	return nil
}

// Sync waits for the primary to confirm what was published. The replicas are
// not asked. They may miss messages, and waiting for them would let a slow one
// hold up the primary.
func (m *Multiplexer) Sync(ctx context.Context) error {
	return m.primary.Sync(ctx)
}

// Close stops the replicas and closes every broker. The replica workers get
// replicaDrainTimeout to publish what is still queued. After that their
// publishes are cancelled, and the messages left count as dropped. Close logs
// the counts of each replica, closes the replicas and then the primary. It
// returns the close errors joined. Calling Close again does nothing.
//
// Close must not run while a Publish is running. The gateway calls it after
// its publisher has returned.
func (m *Multiplexer) Close() error {
	var err error
	m.closeOnce.Do(func() { err = m.close() })
	return err
}

func (m *Multiplexer) close() error {
	m.closed.Store(true)
	for _, r := range m.replicas {
		close(r.queue)
	}
	drain := time.AfterFunc(replicaDrainTimeout, m.stopWorkers)
	m.workers.Wait()
	drain.Stop()
	m.stopWorkers()

	var errs []error
	for _, r := range m.replicas {
		s := r.stats()
		log.Printf("op=replica_stopped replica=%s sent=%d dropped=%d skipped=%d failed=%d",
			s.Name, s.Sent, s.Dropped, s.Skipped, s.Failed)
		if err := r.broker.Close(); err != nil {
			errs = append(errs, fmt.Errorf("replica %s: %w", r.name, err))
		}
	}
	if err := m.primary.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// Stats returns the counters of every replica, in the order given to New.
func (m *Multiplexer) Stats() []ReplicaStats {
	all := make([]ReplicaStats, len(m.replicas))
	for i, r := range m.replicas {
		all[i] = r.stats()
	}
	return all
}

func (r *replica) stats() ReplicaStats {
	return ReplicaStats{
		Name:    r.name,
		Sent:    r.sent.Load(),
		Dropped: r.dropped.Load(),
		Skipped: r.skipped.Load(),
		Failed:  r.failed.Load(),
	}
}

// run is the worker of one replica. It publishes the queued envelopes one at
// a time, in queue order. A pool that ran each envelope on its own goroutine
// would let a later envelope overtake an earlier one. run returns when the
// queue is closed and empty. Once ctx ends, the envelopes still queued count
// as dropped.
func (m *Multiplexer) run(ctx context.Context, r *replica) {
	// skippedWhileOpen counts the envelopes the open breaker skipped since it
	// last opened.
	var skippedWhileOpen uint64
	for e := range r.queue {
		if ctx.Err() != nil {
			r.dropped.Add(1)
			continue
		}
		if !r.breaker.allow() {
			r.skipped.Add(1)
			skippedWhileOpen++
			continue
		}
		if err := m.forward(ctx, r, e); err != nil {
			r.failed.Add(1)
			if r.breaker.failure() {
				skippedWhileOpen = 0
				log.Printf("WARN op=replica_breaker_open replica=%s failures=%d err=%v",
					r.name, r.breaker.failures, err)
			}
			continue
		}
		r.sent.Add(1)
		if r.breaker.success() {
			log.Printf("op=replica_breaker_closed replica=%s skipped=%d", r.name, skippedWhileOpen)
		}
	}
}

// forward declares the exchange of e on the replica the first time it sees
// it, then publishes e. Each call to the replica gets publishTimeout. A
// failed declaration is tried again before the next envelope for that
// exchange. A name that succeeded once is not declared again. A
// rabbitmq.Client declares the exchanges it knows again on every reconnection.
func (m *Multiplexer) forward(ctx context.Context, r *replica, e broker.Envelope) error {
	if !r.declared[e.Exchange] {
		declareCtx, cancel := context.WithTimeout(ctx, m.publishTimeout)
		err := r.broker.DeclareExchange(declareCtx, e.Exchange)
		cancel()
		if err != nil {
			return fmt.Errorf("declare exchange %s: %w", e.Exchange, err)
		}
		r.declared[e.Exchange] = true
	}
	publishCtx, cancel := context.WithTimeout(ctx, m.publishTimeout)
	defer cancel()
	return r.broker.Publish(publishCtx, e)
}
