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
	// Acked messages were handled, and the broker has confirmed their outputs.
	Acked uint64
	// Requeued messages found their partition full and went back to the queue.
	Requeued uint64
	// Rejected messages are not valid FIX, or their handler returned an error.
	Rejected uint64
	// Unsettled messages got no answer, because the processor stopped or the
	// connection was gone. The broker delivers them again.
	Unsettled uint64

	// Published counts the confirmed outputs.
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
// of the partition decodes and handles the message. One goroutine publishes
// the outputs of all workers and acknowledges a message after out has
// confirmed them. A process that dies in between leaves the message without
// an answer. The broker delivers it again, and an output that was already
// published is published twice.
//
// While out waits for its broker, unanswered messages pile up to the
// prefetch, and the source gets no more.
//
// An output that out refuses ends Run with the error. The message keeps its
// place in the queue. A requeue would only bring it back to be refused again.
//
// When ctx ends, the workers still handle what is queued for at most
// cfg.DrainTimeout. When src fails, no answer can reach the broker any more
// and the queued messages are left alone. The outputs of the messages that
// were handled before still go out. The handlers have already counted them.
func Run(ctx context.Context, src Source, out broker.Broker, cfg Config) (Stats, error) {
	// The workers and the output outlive ctx during the drain.
	outCtx, stopOutput := context.WithCancel(context.WithoutCancel(ctx))
	defer stopOutput()
	workCtx, stopWork := context.WithCancel(outCtx)
	defer stopWork()

	srcCtx, stopSource := context.WithCancel(ctx)
	defer stopSource()

	p := &processor{out: out, outgoing: make(chan handled, maxBatch), stop: func() {
		stopSource()
		stopOutput()
	}}
	published := make(chan struct{})
	go func() {
		defer close(published)
		p.publishLoop(outCtx)
	}()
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
	drain := time.AfterFunc(cfg.DrainTimeout, stopOutput)
	// The workers write to outgoing until Close returns.
	p.pool.Close()
	close(p.outgoing)
	<-published
	drain.Stop()

	stats := p.stats()
	log.Printf("op=processor_stopped %s stop_ms=%d", stats, time.Since(stopping).Milliseconds())
	// The output has returned. Nothing writes failure any more.
	return stats, errors.Join(err, p.failure)
}

// processor is the state of one Run. dispatch runs on the goroutine of the
// source, handle on the workers, and publishLoop and report on their own.
type processor struct {
	pool *partition.Pool[broker.Message]
	// outgoing takes the handled messages from the workers to publishLoop.
	outgoing chan handled
	out      broker.Broker
	// stop ends everything after a failure of out, which publishLoop keeps in
	// failure.
	stop    func()
	failure error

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

// handle decodes m and runs the handler of its type. A message with outputs
// goes on to publishLoop, any other is answered here. Once ctx has ended, m is
// left without an answer.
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
	if len(result.Outputs) == 0 {
		p.settle(m.Ack, &p.acked)
		return
	}
	// publishLoop empties the channel to the end. The send cannot hang.
	p.outgoing <- handled{message: m, outputs: result.Outputs}
}

// fail stops the processor and makes Run return err. Nothing is published
// after the first failure.
func (p *processor) fail(err error) {
	p.failure = err
	p.stop()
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
