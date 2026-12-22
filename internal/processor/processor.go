// Package processor reads raw FIX messages from a queue and handles them on a
// pool of partitions. Messages about one instrument are handled in queue
// order, one at a time. Different instruments run in parallel.
package processor

import (
	"context"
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

// Config holds the processor settings.
type Config struct {
	Partitions int
	// PartitionBuffer is the number of messages that can wait for each
	// partition. A partition never fills up when the buffer is at least the
	// prefetch of the source, since no more messages than that are out at the
	// same time.
	PartitionBuffer int
	DrainTimeout    time.Duration
}

// Stats says what happened to the received messages. Received is the sum of
// the other counts except Types.
type Stats struct {
	Received uint64
	// Acked messages were handled.
	Acked uint64
	// Requeued messages found their partition full and went back to the queue.
	Requeued uint64
	// Rejected messages are not valid FIX.
	Rejected uint64
	// Unsettled messages got no answer, because the processor stopped or the
	// connection was gone. The broker delivers them again.
	Unsettled uint64
	// Types counts the decoded messages by MsgType (tag 35).
	Types map[string]uint64
}

// Run handles the messages of src until ctx ends or src fails, and returns
// what it did.
//
// The calling goroutine receives the messages. For each one it reads tag 48
// from the raw bytes, picks the partition and never waits for it. The worker
// of the partition decodes the message and answers the broker when it is
// done. A process that dies in between leaves the message without an answer,
// and the broker delivers it again.
//
// When ctx ends, the workers still handle what is queued for at most
// cfg.DrainTimeout. When src fails, no answer can reach the broker any more
// and the queued messages are left alone.
func Run(ctx context.Context, src Source, cfg Config) (Stats, error) {
	// The workers outlive ctx during the drain.
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()

	p := &processor{types: make(map[string]uint64)}
	p.pool = partition.New(cfg.Partitions, cfg.PartitionBuffer, func(int) func(broker.Message) {
		return func(m broker.Message) { p.handle(workCtx, m) }
	})
	reports := make(chan struct{})
	reportCtx, stopReports := context.WithCancel(ctx)
	go func() {
		defer close(reports)
		p.report(reportCtx)
	}()

	err := src.Run(ctx, p.dispatch)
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
	return stats, err
}

// processor is the state of one Run. dispatch runs on the goroutine of the
// source, handle on the workers and report on its own.
type processor struct {
	pool *partition.Pool[broker.Message]

	received  atomic.Uint64
	acked     atomic.Uint64
	requeued  atomic.Uint64
	rejected  atomic.Uint64
	unsettled atomic.Uint64

	mu    sync.Mutex
	types map[string]uint64

	warnFull, warnInvalid, warnSettle sync.Once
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

// handle decodes m and answers the broker. Once ctx has ended, m is left
// without an answer.
func (p *processor) handle(ctx context.Context, m broker.Message) {
	if ctx.Err() != nil {
		p.unsettled.Add(1)
		return
	}
	msg, err := fix.Decode(m.Body)
	if err != nil {
		// The bytes will not get better. A requeue would deliver them again
		// without end.
		p.warnInvalid.Do(func() { log.Printf("WARN op=message_rejected err=%v", err) })
		p.settle(m.Reject, &p.rejected)
		return
	}
	p.count(msg.MsgType())
	p.settle(m.Ack, &p.acked)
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

func (p *processor) count(msgType string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.types[msgType]++
}

func (p *processor) stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		Received:  p.received.Load(),
		Acked:     p.acked.Load(),
		Requeued:  p.requeued.Load(),
		Rejected:  p.rejected.Load(),
		Unsettled: p.unsettled.Load(),
		Types:     maps.Clone(p.types),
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

// String writes the counts as key=value pairs, the types last and sorted.
func (s Stats) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "received=%d acked=%d requeued=%d rejected=%d unsettled=%d",
		s.Received, s.Acked, s.Requeued, s.Rejected, s.Unsettled)
	for _, msgType := range slices.Sorted(maps.Keys(s.Types)) {
		fmt.Fprintf(&b, " type.%s=%d", msgType, s.Types[msgType])
	}
	return b.String()
}
