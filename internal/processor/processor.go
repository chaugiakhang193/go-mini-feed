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
	"runtime/debug"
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
// never be handled, and the processor rejects it. A panic counts as an error.
// What the handler has changed before it stays changed.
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
	// New calls it once per partition. The handlers of a partition run on one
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
	// Rejected messages are not valid FIX, or their handler returned an error
	// or panicked.
	Rejected uint64
	// Unsettled messages got no answer, because the processor stopped or the
	// connection was gone. The broker delivers them again.
	Unsettled uint64

	// Published counts outputs in batches the broker confirmed in full.
	// A partial batch contributes zero even if some outputs reached the broker.
	Published uint64
	// Skipped messages have a type without a handler. They are acked.
	Skipped uint64
	// Dropped counts by reason the messages that a handler gave no output for.
	// They are acked.
	Dropped map[string]uint64
	// Panicked counts the handler panics by MsgType. The message counts as
	// rejected, or as unsettled when the reject fails.
	Panicked map[string]uint64
	// Types counts the decoded messages by MsgType.
	Types map[string]uint64
}

// Connection is a Source with a connection of its own.
type Connection interface {
	Source
	// Close gives the messages without an answer back to the broker.
	Close() error
}

// Processor handles messages on a fixed set of partitions. The handlers live
// as long as the Processor. What they remember outlasts a lost connection.
type Processor struct {
	cfg      Config
	handlers []map[string]Handler
	counters
}

// New returns a Processor and creates the handlers of every partition.
func New(cfg Config) *Processor {
	p := &Processor{cfg: cfg}
	for i := range cfg.Partitions {
		p.handlers = append(p.handlers, cfg.NewHandlers(i))
	}
	return p
}

// Serve handles the messages of in until ctx ends, and publishes the outputs
// to out. It closes in.
//
// The goroutine of in receives the messages. For each one it reads tag 48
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
// When a source fails, Serve gets the next one from redial and goes on. The
// broker delivers every message without an answer to the new source. Serve
// first finishes with the old ones. Messages that wait for a worker are
// skipped, and the outputs of those already handled go out, since their
// handlers have counted them. Two copies of a message are never in the
// partitions at the same time.
//
// Serve returns an error when out or redial fails. An output that out refuses
// keeps its message in the queue. A requeue would only bring it back to be
// refused again. A source that is lost when ctx ends is logged and not an
// error. The broker has every message without an answer.
//
// When ctx ends, cfg.DrainTimeout bounds the time to start more work or wait
// for output confirms. An ongoing handler or settlement can outlast it.
func (p *Processor) Serve(ctx context.Context, in Connection, redial func(context.Context) (Connection, error), out broker.Broker) error {
	reports := make(chan struct{})
	reportCtx, stopReports := context.WithCancel(ctx)
	go func() {
		defer close(reports)
		p.report(reportCtx)
	}()
	defer func() {
		stopReports()
		<-reports
		log.Printf("op=processor_stopped %s", p.Stats())
	}()

	for {
		srcErr, outErr := p.run(ctx, in, out)
		if err := in.Close(); err != nil {
			log.Printf("WARN op=source_close_failed err=%v", err)
		}
		if outErr != nil {
			return errors.Join(srcErr, outErr)
		}
		if srcErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			log.Printf("WARN op=source_lost action=stop err=%v", srcErr)
			return nil
		}
		log.Printf("WARN op=source_lost action=reconnect err=%v", srcErr)
		var err error
		if in, err = redial(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("source: %w", err)
		}
	}
}

// run handles the messages of src until ctx ends, src fails or out refuses an
// output. It returns the errors of both sides when every message has an
// outcome.
func (p *Processor) run(ctx context.Context, src Source, out broker.Broker) (srcErr, outErr error) {
	// The workers and the output outlive ctx during the drain.
	outCtx, stopOutput := context.WithCancel(context.WithoutCancel(ctx))
	defer stopOutput()
	workCtx, stopWork := context.WithCancel(outCtx)
	defer stopWork()
	srcCtx, stopSource := context.WithCancel(ctx)
	defer stopSource()

	r := &run{Processor: p, out: out, outgoing: make(chan handled, maxBatch), stop: func() {
		stopSource()
		stopOutput()
	}}
	published := make(chan struct{})
	go func() {
		defer close(published)
		r.publishLoop(outCtx)
	}()
	r.pool = partition.New(p.cfg.Partitions, p.cfg.PartitionBuffer, func(i int) func(broker.Message) {
		return func(m broker.Message) { r.handle(workCtx, p.handlers[i], m) }
	})
	stopDrain := afterEnd(ctx, p.cfg.DrainTimeout, stopOutput)
	defer stopDrain()

	srcErr = src.Run(srcCtx, r.dispatch)
	if srcErr != nil {
		// No answer can reach the broker any more. While ctx lives the output
		// has all the time it needs. The next source needs the same broker.
		stopWork()
	}
	// The workers write to outgoing until Close returns.
	r.pool.Close()
	close(r.outgoing)
	<-published
	return srcErr, r.failure
}

// afterEnd calls f once d has passed since the end of ctx, unless stop is
// called before.
func afterEnd(ctx context.Context, d time.Duration, f func()) (stop func()) {
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-stopped:
			return
		}
		select {
		case <-time.After(d):
			f()
		case <-stopped:
		}
	}()
	return func() { close(stopped) }
}

// run is the state of a Processor on one source. dispatch runs on the
// goroutine of the source, handle on the workers and publishLoop on its own.
type run struct {
	*Processor
	pool *partition.Pool[broker.Message]
	// outgoing takes the handled messages from the workers to publishLoop.
	outgoing chan handled
	out      broker.Broker
	// stop ends everything after a failure of out, which publishLoop keeps in
	// failure.
	stop    func()
	failure error
}

// counters add up over all sources.
type counters struct {
	received  atomic.Uint64
	acked     atomic.Uint64
	requeued  atomic.Uint64
	rejected  atomic.Uint64
	unsettled atomic.Uint64
	inFlight  atomic.Int64
	published atomic.Uint64
	skipped   atomic.Uint64
	dropped   tally
	panicked  tally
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
func (p *run) dispatch(m broker.Message) {
	p.received.Add(1)
	p.inFlight.Add(1)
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
func (p *run) handle(ctx context.Context, handlers map[string]Handler, m broker.Message) {
	if ctx.Err() != nil {
		p.leaveUnsettled(1)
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
		if p.settle(m.Ack, &p.acked) {
			p.skipped.Add(1)
		}
		return
	}
	result, err := call(handler, msg)
	if failure, ok := errors.AsType[*panicError](err); ok {
		if p.panicked.add(msgType) == 1 {
			key, _ := fix.Scan(m.Body, fix.TagSecurityID)
			log.Printf("ERROR op=handler_panic type=%s security_id=%s err=%v\n%s", msgType, key, failure, failure.stack)
		}
		p.settle(m.Reject, &p.rejected)
		return
	}
	if err != nil {
		p.reject(m, fmt.Errorf("type %s: %w", msgType, err))
		return
	}
	if len(result.Outputs) == 0 {
		if p.settle(m.Ack, &p.acked) && result.Dropped != "" && p.dropped.add(result.Dropped) == 1 {
			log.Printf("WARN op=message_dropped reason=%s type=%s", result.Dropped, msgType)
		}
		return
	}
	// publishLoop empties the channel to the end. The send cannot hang.
	p.outgoing <- handled{message: m, outputs: result.Outputs}
}

// panicError is a panic of a handler.
type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string { return fmt.Sprint(e.value) }

// call runs handler on msg and returns a panic as a *panicError. Without it
// the process dies before the message has an answer. The broker then delivers
// the message again, and the next process dies of it too.
func call(handler Handler, msg fix.Message) (result Result, err error) {
	// With GODEBUG=panicnil=1, recover returns nil after a panic(nil).
	returned := false
	defer func() {
		if v := recover(); !returned {
			result, err = Result{}, &panicError{value: v, stack: debug.Stack()}
		}
	}()
	result, err = handler(msg)
	returned = true
	return result, err
}

// fail stops the run and makes it return err. Nothing is published
// after the first failure.
func (p *run) fail(err error) {
	p.failure = err
	p.stop()
}

// reject tells the broker to drop m. The bytes will not get better, and a
// requeue would deliver them again without end.
func (p *run) reject(m broker.Message, err error) {
	p.warnRejected.Do(func() { log.Printf("WARN op=message_rejected err=%v", err) })
	p.settle(m.Reject, &p.rejected)
}

// leaveUnsettled counts messages the broker can deliver again.
func (p *run) leaveUnsettled(n int) {
	p.unsettled.Add(uint64(n))
	p.inFlight.Add(-int64(n))
}

// settle reports whether the answer was sent. A failed answer leaves the
// message with the broker.
func (p *run) settle(answer func() error, counter *atomic.Uint64) bool {
	if err := answer(); err != nil {
		p.leaveUnsettled(1)
		p.warnSettle.Do(func() { log.Printf("WARN op=settle_failed err=%v", err) })
		return false
	}
	counter.Add(1)
	p.inFlight.Add(-1)
	return true
}

// Stats returns the counts so far. It may be called from any goroutine.
func (p *Processor) Stats() Stats {
	return Stats{
		Received:  p.received.Load(),
		Acked:     p.acked.Load(),
		Requeued:  p.requeued.Load(),
		Rejected:  p.rejected.Load(),
		Unsettled: p.unsettled.Load(),
		Published: p.published.Load(),
		Skipped:   p.skipped.Load(),
		Dropped:   p.dropped.snapshot(),
		Panicked:  p.panicked.snapshot(),
		Types:     p.types.snapshot(),
	}
}

// report logs the counts every countInterval while messages arrive.
func (p *Processor) report(ctx context.Context) {
	ticker := time.NewTicker(countInterval)
	defer ticker.Stop()
	var last uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats := p.Stats()
			if stats.Received != last {
				last = stats.Received
				log.Printf("op=messages %s", stats)
			}
		}
	}
}

// String writes the counts as key=value pairs. The drop reasons, the panics
// and the types come last, each sorted by name.
func (s Stats) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "received=%d acked=%d requeued=%d rejected=%d unsettled=%d published=%d skipped=%d",
		s.Received, s.Acked, s.Requeued, s.Rejected, s.Unsettled, s.Published, s.Skipped)
	for _, reason := range slices.Sorted(maps.Keys(s.Dropped)) {
		fmt.Fprintf(&b, " dropped.%s=%d", reason, s.Dropped[reason])
	}
	for _, msgType := range slices.Sorted(maps.Keys(s.Panicked)) {
		fmt.Fprintf(&b, " panic.%s=%d", msgType, s.Panicked[msgType])
	}
	for _, msgType := range slices.Sorted(maps.Keys(s.Types)) {
		fmt.Fprintf(&b, " type.%s=%d", msgType, s.Types[msgType])
	}
	return b.String()
}
