// Package processor reads raw FIX messages from a queue, passes each one to
// the handler of its type and publishes what the handler returns. Messages
// about one instrument are handled in queue order, one at a time. Different
// instruments run in parallel.
package processor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/broker/rabbitmq"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/partition"
)

// countInterval is how often the message counts are logged while messages
// keep arriving.
const countInterval = 10 * time.Second

var _ Source = (*rabbitmq.Consumer)(nil)

// Source delivers the messages of one queue. *rabbitmq.Consumer implements it.
type Source interface {
	Run(ctx context.Context, deliver func(broker.Message)) error
}

// Handler handles the messages of one type. It decides what to publish and
// leaves the publishing to the processor. An error means that the message can
// never be handled, and the processor rejects it.
type Handler func(msg fix.Message) (Result, error)

// Result is what a Handler makes of one message.
type Result struct {
	// Outputs are published in order before the message is acknowledged.
	Outputs []broker.Envelope
	// Dropped names the reason why a valid message has no output although its
	// type normally has one. The processor counts it under that name.
	Dropped string
}

// Config holds the processor settings.
type Config struct {
	Partitions int
	// PartitionBuffer is the number of messages that can wait for each
	// partition. A partition never fills up when the buffer is at least the
	// prefetch of the source, since no more messages than that are out at the
	// same time.
	PartitionBuffer int
	DrainTimeout    time.Duration
	// NewHandlers returns the handlers of one partition by MsgType (tag 35).
	// Run calls it once per partition. The handlers of a partition run on one
	// goroutine and may share state without a lock. A message whose type has
	// no handler is acknowledged and counted as skipped.
	NewHandlers func(partition int) map[string]Handler
}

// Stats says what happened to the received messages. Received is the sum of
// Acked, Requeued, Rejected and Unsettled.
type Stats struct {
	Received uint64
	// Acked messages were handled, and their outputs are published.
	Acked uint64
	// Requeued messages found their partition full and went back to the queue.
	Requeued uint64
	// Rejected messages are not valid FIX, or their handler returned an error.
	Rejected uint64
	// Unsettled messages got no answer, because the processor stopped or the
	// connection was gone. The broker delivers them again.
	Unsettled uint64

	// Published counts the outputs.
	Published uint64
	// Skipped messages have a type without a handler. They are acked.
	Skipped uint64
	// Dropped counts by reason the messages that a handler gave no output for.
	// They are acked.
	Dropped map[string]uint64
	// Types counts the decoded messages by MsgType.
	Types map[string]uint64
}

// Run handles the messages of src and publishes the outputs to out until ctx
// ends, src fails or out refuses an output. It returns what it did.
//
// The calling goroutine receives the messages. For each one it reads tag 48
// from the raw bytes, picks the partition and never waits for it. The worker
// of the partition decodes the message, publishes its outputs and then
// acknowledges it. A process that dies in between leaves the message without
// an answer. The broker delivers it again, and an output that was already
// published is published twice.
//
// out is used by one worker at a time. While it waits for its broker every
// worker waits, and the prefetch stops the source.
//
// An output that out refuses ends Run with the error. The message keeps its
// place in the queue. A requeue would only bring it back to be refused again.
//
// When ctx ends, the workers still handle what is queued for at most
// cfg.DrainTimeout. When src fails, no answer can reach the broker any more
// and the queued messages are left alone.
func Run(ctx context.Context, src Source, out broker.Broker, cfg Config) (Stats, error) {
	// The workers outlive ctx during the drain.
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()

	srcCtx, stopSource := context.WithCancel(ctx)
	defer stopSource()

	p := &processor{out: out, stop: func() {
		stopSource()
		stopWork()
	}}
	p.pool = partition.New(cfg.Partitions, cfg.PartitionBuffer, func(i int) func(broker.Message) {
		handlers := cfg.NewHandlers(i)
		return func(m broker.Message) { p.handle(workCtx, handlers, m) }
	})
	reports := make(chan struct{})
	reportCtx, stopReports := context.WithCancel(srcCtx)
	go func() {
		defer close(reports)
		p.report(reportCtx)
	}()

	err := src.Run(srcCtx, p.dispatch)
	stopping := time.Now()
	stopReports()
	<-reports
	if err != nil {
		stopWork()
	}
	drain := time.AfterFunc(cfg.DrainTimeout, stopWork)
	p.pool.Close()
	drain.Stop()

	stats := p.stats()
	log.Printf("op=processor_stopped %s stop_ms=%d", stats, time.Since(stopping).Milliseconds())
	// The workers have returned. Nothing writes failure any more.
	return stats, errors.Join(err, p.failure)
}

// processor is the state of one Run. dispatch runs on the goroutine of the
// source, handle on the workers and report on its own.
type processor struct {
	pool *partition.Pool[broker.Message]
	// stop ends the source and the workers after a failure of out.
	stop     func()
	failOnce sync.Once
	failure  error

	// publishing guards out. A rabbitmq.Client is not safe for concurrent use.
	publishing sync.Mutex
	out        broker.Broker

	received  atomic.Uint64
	acked     atomic.Uint64
	requeued  atomic.Uint64
	rejected  atomic.Uint64
	unsettled atomic.Uint64
	published atomic.Uint64
	skipped   atomic.Uint64
	dropped   tally
	types     tally

	warnFull, warnRejected, warnSettle sync.Once
}

// tally counts events by name.
type tally struct {
	mu     sync.Mutex
	counts map[string]uint64
}

// add counts one event and returns how often name has been counted.
func (t *tally) add(name string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.counts == nil {
		t.counts = make(map[string]uint64)
	}
	t.counts[name]++
	return t.counts[name]
}

func (t *tally) snapshot() map[string]uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.counts)
}

// dispatch queues m on the partition of its instrument. A message without
// tag 48, such as a heartbeat, goes to the partition of the empty key.
func (p *processor) dispatch(m broker.Message) {
	p.received.Add(1)
	key, _ := fix.Scan(m.Body, fix.TagSecurityID)
	if p.pool.Offer(key, m) {
		return
	}
	p.warnFull.Do(func() {
		log.Printf("WARN op=partition_full security_id=%s hint=raise processor.partition_buffer to rabbitmq.prefetch", key)
	})
	p.settle(m.Requeue, &p.requeued)
}

// handle decodes m, runs the handler of its type, publishes the outputs and
// answers the broker. Once ctx has ended, m is left without an answer.
func (p *processor) handle(ctx context.Context, handlers map[string]Handler, m broker.Message) {
	if ctx.Err() != nil {
		p.unsettled.Add(1)
		return
	}
	msg, err := fix.Decode(m.Body)
	if err != nil {
		p.reject(m, err)
		return
	}
	msgType := msg.MsgType()
	p.types.add(msgType)
	handler, ok := handlers[msgType]
	if !ok {
		p.skipped.Add(1)
		p.settle(m.Ack, &p.acked)
		return
	}
	result, err := handler(msg)
	if err != nil {
		p.reject(m, fmt.Errorf("type %s: %w", msgType, err))
		return
	}
	if result.Dropped != "" && p.dropped.add(result.Dropped) == 1 {
		log.Printf("WARN op=message_dropped reason=%s type=%s", result.Dropped, msgType)
	}
	for _, e := range result.Outputs {
		if err := p.publish(ctx, e); err != nil {
			p.unsettled.Add(1)
			// The end of ctx is a stop and not a failure of the broker.
			if ctx.Err() == nil {
				p.fail(fmt.Errorf("publish to %s: %w", e.Exchange, err))
			}
			return
		}
	}
	p.settle(m.Ack, &p.acked)
}

// fail keeps the first failure of out for Run to return and stops the
// processor.
func (p *processor) fail(err error) {
	p.failOnce.Do(func() { p.failure = err })
	p.stop()
}

func (p *processor) publish(ctx context.Context, e broker.Envelope) error {
	p.publishing.Lock()
	defer p.publishing.Unlock()
	if err := p.out.Publish(ctx, e); err != nil {
		return err
	}
	p.published.Add(1)
	return nil
}

// reject tells the broker to drop m. The bytes will not get better, and a
// requeue would deliver them again without end.
func (p *processor) reject(m broker.Message, err error) {
	p.warnRejected.Do(func() { log.Printf("WARN op=message_rejected err=%v", err) })
	p.settle(m.Reject, &p.rejected)
}

// settle sends one answer to the broker and counts it. An answer that cannot
// be sent leaves the message with the broker.
func (p *processor) settle(answer func() error, counter *atomic.Uint64) {
	if err := answer(); err != nil {
		p.unsettled.Add(1)
		p.warnSettle.Do(func() { log.Printf("WARN op=settle_failed err=%v", err) })
		return
	}
	counter.Add(1)
}

func (p *processor) stats() Stats {
	return Stats{
		Received:  p.received.Load(),
		Acked:     p.acked.Load(),
		Requeued:  p.requeued.Load(),
		Rejected:  p.rejected.Load(),
		Unsettled: p.unsettled.Load(),
		Published: p.published.Load(),
		Skipped:   p.skipped.Load(),
		Dropped:   p.dropped.snapshot(),
		Types:     p.types.snapshot(),
	}
}

// report logs the counts every countInterval while messages arrive.
func (p *processor) report(ctx context.Context) {
	ticker := time.NewTicker(countInterval)
	defer ticker.Stop()
	var last uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats := p.stats()
			if stats.Received != last {
				last = stats.Received
				log.Printf("op=messages %s", stats)
			}
		}
	}
}

// String writes the counts as key=value pairs. The drop reasons and the types
// come last, each sorted by name.
func (s Stats) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "received=%d acked=%d requeued=%d rejected=%d unsettled=%d published=%d skipped=%d",
		s.Received, s.Acked, s.Requeued, s.Rejected, s.Unsettled, s.Published, s.Skipped)
	for _, reason := range slices.Sorted(maps.Keys(s.Dropped)) {
		fmt.Fprintf(&b, " dropped.%s=%d", reason, s.Dropped[reason])
	}
	for _, msgType := range slices.Sorted(maps.Keys(s.Types)) {
		fmt.Fprintf(&b, " type.%s=%d", msgType, s.Types[msgType])
	}
	return b.String()
}
