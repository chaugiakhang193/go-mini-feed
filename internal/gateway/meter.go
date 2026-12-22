package gateway

import (
	"maps"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/chaugiakhang193/go-mini-feed/internal/monitor"
)

var (
	packetsTotal     = monitor.Counter("feed_gateway_packets_total", "Packets that reached the publisher, by group.", "group")
	droppedTotal     = monitor.Counter("feed_gateway_dropped_total", "Packets dropped because the queue was full, by group.", "group")
	publishedTotal   = monitor.Counter("feed_gateway_published_total", "Packets the broker has confirmed.")
	unpublishedTotal = monitor.Counter("feed_gateway_unpublished_total", "Packets given up.")
	queueLength      = monitor.Gauge("feed_gateway_queue_length", "Packets waiting for the publisher.")
	queueCapacity    = monitor.Gauge("feed_gateway_queue_capacity", "Packets the queue has room for.")
)

// Meter shows the counts of a Run while it is running. The publisher owns its
// Stats and copies them here after every batch. A nil Meter ignores them. The
// zero value is ready to use, for one Run.
type Meter struct {
	mu       sync.Mutex
	stats    Stats
	sources  []Source
	length   func() int
	capacity int
}

func (m *Meter) start(sources []Source, length func() int, capacity int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sources, m.length, m.capacity = sources, length, capacity
	m.stats.Packets = make(map[string]uint64, len(sources))
}

func (m *Meter) update(s Stats) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats.Published, m.stats.Unpublished = s.Published, s.Unpublished
	maps.Copy(m.stats.Packets, s.Packets)
}

// Metrics returns the counts for a scrape.
func (m *Meter) Metrics() prometheus.Collector {
	families := []monitor.Family{packetsTotal, droppedTotal, publishedTotal, unpublishedTotal, queueLength, queueCapacity}
	return monitor.Snapshot(families, func(emit monitor.Emit) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.length == nil {
			return
		}
		for group, n := range m.stats.Packets {
			emit(packetsTotal, float64(n), group)
		}
		for group, n := range droppedByGroup(m.sources) {
			emit(droppedTotal, float64(n), group)
		}
		emit(publishedTotal, float64(m.stats.Published))
		emit(unpublishedTotal, float64(m.stats.Unpublished))
		emit(queueLength, float64(m.length()))
		emit(queueCapacity, float64(m.capacity))
	})
}
