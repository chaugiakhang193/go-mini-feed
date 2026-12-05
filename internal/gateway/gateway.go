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

// countPrefix starts the key of every per-group count in a log line.
const countPrefix = "packets."

var _ Source = (*multicast.Listener)(nil)

// Source is a reader of one group. *multicast.Listener implements it.
type Source interface {
	Group() string
	Run(ctx context.Context, out chan<- multicast.Packet) error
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
}

// Stats is what a Run did.
type Stats struct {
	Packets     map[string]uint64
	Published   uint64
	Unpublished uint64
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
	pubCtx, pubCancel := context.WithCancel(context.WithoutCancel(ctx))
	defer pubCancel()
	publisherDone := make(chan Stats, 1)
	go func() { publisherDone <- publish(pubCtx, b, cfg.Routes, groups, out) }()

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
	log.Printf("op=gateway_stopped %s published=%d unpublished=%d stop_ms=%d",
		formatCounts(stats.Packets), stats.Published, stats.Unpublished, time.Since(stopping).Milliseconds())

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
// A failed publish is counted and the loop goes on. The first failure is
// logged. The next ones are not. A broker that refuses one packet usually
// refuses the following ones too.
func publish(ctx context.Context, b broker.Broker, routes map[string]Route, groups []string, out <-chan multicast.Packet) Stats {
	stats := Stats{Packets: make(map[string]uint64, len(groups))}
	for _, g := range groups {
		stats.Packets[g] = 0
	}
	var reported uint64
	warned := false
	ticker := time.NewTicker(countInterval)
	defer ticker.Stop()
	for {
		select {
		case p, ok := <-out:
			if !ok {
				return stats
			}
			stats.Packets[p.Group]++
			route := routes[p.Group]
			err := b.Publish(ctx, broker.Envelope{Exchange: route.Exchange, RoutingKey: route.RoutingKey, Body: p.Data})
			if err == nil {
				stats.Published++
				continue
			}
			stats.Unpublished++
			if !warned {
				warned = true
				log.Printf("WARN op=publish_abandoned err=%v", err)
			}
		case <-ticker.C:
			if total := stats.Published + stats.Unpublished; total != reported {
				log.Printf("op=packets total=%d published=%d %s", total, stats.Published, formatCounts(stats.Packets))
				reported = total
			}
		}
	}
}

// formatCounts writes the counts as packets.<group>=n pairs sorted by group
// name. The fixed keys of the log lines (op, total, published, unpublished,
// stop_ms) hold no dot. Validate accepts only lower-case letters, digits and
// underscores in a group name. Every pair stays one key=value field.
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
