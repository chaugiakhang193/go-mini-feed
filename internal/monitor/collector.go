package monitor

import "github.com/prometheus/client_golang/prometheus"

// Family is one metric with at most one label.
type Family struct {
	desc *prometheus.Desc
	kind prometheus.ValueType
}

// Counter describes a metric that only grows. labels is empty or one name.
func Counter(name, help string, labels ...string) Family {
	return Family{prometheus.NewDesc(name, help, labels, nil), prometheus.CounterValue}
}

// Gauge describes a metric that goes up and down.
func Gauge(name, help string, labels ...string) Family {
	return Family{prometheus.NewDesc(name, help, labels, nil), prometheus.GaugeValue}
}

// Emit reports the value of a family during a scrape, with a value for its
// label if it has one.
type Emit func(f Family, value float64, label ...string)

// Snapshot turns the counts a component already keeps into a Collector. read
// runs once per scrape and emits every value. The hot path has no second set
// of counters to update.
func Snapshot(families []Family, read func(Emit)) prometheus.Collector {
	return snapshot{families, read}
}

type snapshot struct {
	families []Family
	read     func(Emit)
}

func (s snapshot) Describe(ch chan<- *prometheus.Desc) {
	for _, f := range s.families {
		ch <- f.desc
	}
}

func (s snapshot) Collect(ch chan<- prometheus.Metric) {
	s.read(func(f Family, value float64, label ...string) {
		ch <- prometheus.MustNewConstMetric(f.desc, f.kind, value, label...)
	})
}
