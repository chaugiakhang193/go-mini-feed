package processor

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/chaugiakhang193/go-mini-feed/internal/monitor"
)

var (
	receivedTotal  = monitor.Counter("feed_processor_received_total", "Messages received from the input queue.")
	outcomesTotal  = monitor.Counter("feed_processor_outcomes_total", "Messages by what became of them.", "outcome")
	publishedTotal = monitor.Counter("feed_processor_published_total", "Outputs the broker has confirmed.")
	skippedTotal   = monitor.Counter("feed_processor_skipped_total", "Acknowledged messages of a type without a handler.")
	droppedTotal   = monitor.Counter("feed_processor_dropped_total", "Acknowledged messages without an output, by reason.", "reason")
	unanswered     = monitor.Gauge("feed_processor_unanswered", "Messages in the partitions or waiting for a confirm.")
)

// Metrics returns the counts of p for a scrape.
func (p *Processor) Metrics() prometheus.Collector {
	families := []monitor.Family{receivedTotal, outcomesTotal, publishedTotal, skippedTotal, droppedTotal, unanswered}
	return monitor.Snapshot(families, func(emit monitor.Emit) {
		s := p.Stats()
		emit(receivedTotal, float64(s.Received))
		emit(outcomesTotal, float64(s.Acked), "acked")
		emit(outcomesTotal, float64(s.Requeued), "requeued")
		emit(outcomesTotal, float64(s.Rejected), "rejected")
		emit(outcomesTotal, float64(s.Unsettled), "unsettled")
		emit(publishedTotal, float64(s.Published))
		emit(skippedTotal, float64(s.Skipped))
		for reason, n := range s.Dropped {
			emit(droppedTotal, float64(n), reason)
		}
		emit(unanswered, float64(s.Received)-float64(s.Acked+s.Requeued+s.Rejected+s.Unsettled))
	})
}
