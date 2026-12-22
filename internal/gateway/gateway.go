// Package gateway publishes the packets of the multicast listeners to a
// broker. One publisher reads the channel every listener writes to and sends
// each packet to the exchange and routing key of its group.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

// countInterval is how often the packet counts are logged while packets keep
// arriving. Logging per packet would flood the log at feed rates.
const countInterval = 10 * time.Second

// maxBatch is the number of packets sent between two waits for the broker. A
// wait costs a round trip and a write to disk. The packets that queue up
// meanwhile share the next one.
const maxBatch = 500

// countPrefix starts the key of every per-group count in a log line.
const countPrefix = "packets."

var _ Source = (*multicast.Listener)(nil)

// Source is a reader of one group. *multicast.Listener implements it.
type Source interface {
	Group() string
	Run(ctx context.Context, out chan<- multicast.Packet) error
	// Dropped returns the number of packets Run dropped because out was
	// full.
	Dropped() uint64
}

// Route is the destination of one group.
type Route struct {
	Exchange   string
	RoutingKey string
}

// Config holds the gateway settings.
type Config struct {
	QueueSize    int
	DrainTimeout time.Duration
	Routes       map[string]Route
	// Meter shows the counts while Run is running. It may be nil.
	Meter *Meter
}

// Stats is what a Run did. Packets counts the packets that reached the
// publisher. Published counts those the broker has confirmed, when b asks for
// confirms. An unpublished packet may still have reached the broker, if the
// wait for its confirm was cut short. Dropped counts, per group, the packets
// the sources dropped because the queue was full.
type Stats struct {
	Packets     map[string]uint64
	Published   uint64
	Unpublished uint64
	Dropped     map[string]uint64
}

// Run publishes what the sources deliver until ctx ends or one source fails,
// and returns what it did.
//
// Every group of sources must have a route. Run declares the exchanges of the
// routes, in name order, before any source starts. A failed declaration is
// returned and no source runs.
//
// One publisher goroutine reads the channel the sources share. The packets of
// one group reach the broker in the order the source read them.
//
// A source does not wait for room in the queue. The packets it drops while
// the queue is full are counted per group in the log lines and in Stats.
//
// When the sources have stopped, the publisher still sends what is queued.
// It uses a context of its own for that. Publish returns the context error at
// once when its context has ended, and the queue would be lost. cfg.DrainTimeout
// ends the drain. The packets left after that count as unpublished.
func Run(ctx context.Context, b broker.Broker, cfg Config, sources []Source) (Stats, error) {
	if err := checkRoutes(cfg.Routes, sources); err != nil {
		return Stats{}, err
	}
	if err := declareExchanges(ctx, b, cfg.Routes, sources); err != nil {
		return Stats{}, err
	}

	groups := make([]string, len(sources))
	for i, s := range sources {
		groups[i] = s.Group()
	}
	out := make(chan multicast.Packet, cfg.QueueSize)
	cfg.Meter.start(sources, func() int { return len(out) }, cfg.QueueSize)
	pubCtx, pubCancel := context.WithCancel(context.WithoutCancel(ctx))
	defer pubCancel()
	publisherDone := make(chan Stats, 1)
	go func() { publisherDone <- publish(pubCtx, b, cfg.Routes, cfg.Meter, sources, groups, out) }()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, len(sources))
	var wg sync.WaitGroup
	for _, s := range sources {
		wg.Go(func() {
			if err := s.Run(runCtx, out); err != nil {
				errs <- err
				cancel()
			}
		})
	}

	<-runCtx.Done()
	stopping := time.Now()
	// A send on a closed channel panics. The channel is closed only after
	// every source has returned.
	wg.Wait()
	close(out)
	drain := time.AfterFunc(cfg.DrainTimeout, pubCancel)
	stats := <-publisherDone
	drain.Stop()
	pubCancel()
	stats.Dropped = droppedByGroup(sources)
	log.Printf("op=gateway_stopped %s published=%d unpublished=%d stop_ms=%d dropped=%d",
		formatCounts(stats.Packets), stats.Published, stats.Unpublished, time.Since(stopping).Milliseconds(), sum(stats.Dropped))

	close(errs)
	var all []error
	for err := range errs {
		all = append(all, err)
	}
	return stats, errors.Join(all...)
}

// checkRoutes returns an error for the first source whose group has no route.
func checkRoutes(routes map[string]Route, sources []Source) error {
	for _, s := range sources {
		if _, ok := routes[s.Group()]; !ok {
			return fmt.Errorf("group %s has no route", s.Group())
		}
	}
	return nil
}

// declareExchanges declares each exchange the sources route to once, in name
// order.
func declareExchanges(ctx context.Context, b broker.Broker, routes map[string]Route, sources []Source) error {
	names := make(map[string]struct{})
	for _, s := range sources {
		names[routes[s.Group()].Exchange] = struct{}{}
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if err := b.DeclareExchange(ctx, name); err != nil {
			return fmt.Errorf("declare exchange %s: %w", name, err)
		}
	}
	return nil
}

// publish is the publisher goroutine. It sends every packet of out until the
// channel is closed and logs the counts every countInterval while they grow.
// A group that delivers no packet still appears in the result with a count of
// 0.
//
// The packets that are waiting go out as one batch, and one Sync confirms them
// all. A single packet is a batch of its own. The slower the broker answers,
// the larger the batches get.
//
// A failed publish is counted and the loop goes on. The first failure is
// logged. The next ones are not. A broker that refuses one packet usually
// refuses the following ones too.
//
// Every countInterval it also reads the drop counts of the sources. The first
// drop of a group is logged once as a warning. The periodic line carries the
// total. The ticker is read between publishes. A publish that waits for the
// broker delays both lines until it returns.
func publish(ctx context.Context, b broker.Broker, routes map[string]Route, meter *Meter, sources []Source, groups []string, out <-chan multicast.Packet) Stats {
	stats := Stats{Packets: make(map[string]uint64, len(groups))}
	for _, g := range groups {
		stats.Packets[g] = 0
	}
	var reported, reportedDropped uint64
	full := make(map[string]bool, len(groups))
	warned := false
	abandon := func(n uint64, err error) {
		stats.Unpublished += n
		if !warned {
			warned = true
			log.Printf("WARN op=publish_abandoned err=%v", err)
		}
	}
	ticker := time.NewTicker(countInterval)
	defer ticker.Stop()
	for {
		select {
		case p, ok := <-out:
			if !ok {
				return stats
			}
			var sent uint64
			for n, more := 1, true; more; n++ {
				stats.Packets[p.Group]++
				route := routes[p.Group]
				err := b.Publish(ctx, broker.Envelope{Exchange: route.Exchange, RoutingKey: route.RoutingKey, Body: p.Data})
				if err != nil {
					abandon(1, err)
				} else {
					sent++
				}
				if n == maxBatch {
					break
				}
				p, more = next(out)
			}
			if sent > 0 {
				if err := b.Sync(ctx); err != nil {
					abandon(sent, err)
				} else {
					stats.Published += sent
				}
			}
			meter.update(stats)
		case <-ticker.C:
			dropped := droppedByGroup(sources)
			warnFull(full, dropped)
			total, totalDropped := stats.Published+stats.Unpublished, sum(dropped)
			if total != reported || totalDropped != reportedDropped {
				log.Printf("op=packets total=%d published=%d %s dropped=%d", total, stats.Published, formatCounts(stats.Packets), totalDropped)
				reported, reportedDropped = total, totalDropped
			}
		}
	}
}

// next returns a packet that is already waiting. ok is false when there is
// none, or when out is closed and empty.
func next(out <-chan multicast.Packet) (p multicast.Packet, ok bool) {
	select {
	case p, ok = <-out:
	default:
	}
	return p, ok
}

// droppedByGroup adds up the drop counts of the sources per group.
func droppedByGroup(sources []Source) map[string]uint64 {
	dropped := make(map[string]uint64, len(sources))
	for _, s := range sources {
		dropped[s.Group()] += s.Dropped()
	}
	return dropped
}

// warnFull logs WARN op=queue_full for every group whose drop count is above
// 0 for the first time. full holds the groups already logged. A queue that
// stays full keeps dropping, and one line per group is enough to point at it.
func warnFull(full map[string]bool, dropped map[string]uint64) {
	for _, g := range slices.Sorted(maps.Keys(dropped)) {
		if dropped[g] > 0 && !full[g] {
			full[g] = true
			log.Printf("WARN op=queue_full group=%s dropped=%d", g, dropped[g])
		}
	}
}

// sum adds up the values of counts.
func sum(counts map[string]uint64) uint64 {
	var total uint64
	for _, n := range counts {
		total += n
	}
	return total
}

// formatCounts writes the counts as packets.<group>=n pairs sorted by group
// name. The fixed keys of the log lines (op, total, published, unpublished,
// stop_ms, dropped) hold no dot. Validate accepts only lower-case letters,
// digits and underscores in a group name. Every pair stays one key=value
// field.
func formatCounts(counts map[string]uint64) string {
	var b strings.Builder
	for i, group := range slices.Sorted(maps.Keys(counts)) {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%s%s=%d", countPrefix, group, counts[group])
	}
	return b.String()
}
