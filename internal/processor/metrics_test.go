package processor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
)

func TestMetricsShowTheStats(t *testing.T) {
	a := &answers{}
	p := New(handleX(func(msg fix.Message) (Result, error) {
		switch seq, _ := msg.Get(fix.TagMsgSeqNum); seq {
		case "1":
			return Result{Outputs: []broker.Envelope{{}, {}}}, nil
		case "2":
			return Result{Dropped: "no_definition"}, nil
		case "3":
			return Result{}, errors.New("no price")
		default:
			panic("no level")
		}
	}))
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		for seq := 1; seq <= 4; seq++ {
			deliver(tick(t, "XX01", seq, a))
		}
		return nil
	})
	srcErr, outErr := p.run(context.Background(), src, &output{log: a})
	require.NoError(t, errors.Join(srcErr, outErr))

	assert.NoError(t, testutil.CollectAndCompare(p.Metrics(), strings.NewReader(`
# HELP feed_processor_dropped_total Acknowledged messages without an output, by reason.
# TYPE feed_processor_dropped_total counter
feed_processor_dropped_total{reason="no_definition"} 1
# HELP feed_processor_outcomes_total Messages by what became of them.
# TYPE feed_processor_outcomes_total counter
feed_processor_outcomes_total{outcome="acked"} 2
feed_processor_outcomes_total{outcome="rejected"} 2
feed_processor_outcomes_total{outcome="requeued"} 0
feed_processor_outcomes_total{outcome="unsettled"} 0
# HELP feed_processor_panics_total Handler panics by type. A redelivered message can panic again.
# TYPE feed_processor_panics_total counter
feed_processor_panics_total{type="X"} 1
# HELP feed_processor_published_total Outputs in fully confirmed batches. Partially confirmed batches contribute zero.
# TYPE feed_processor_published_total counter
feed_processor_published_total 2
# HELP feed_processor_received_total Messages received from the input queue.
# TYPE feed_processor_received_total counter
feed_processor_received_total 4
# HELP feed_processor_skipped_total Acknowledged messages of a type without a handler.
# TYPE feed_processor_skipped_total counter
feed_processor_skipped_total 0
# HELP feed_processor_unanswered Received messages that still await an outcome.
# TYPE feed_processor_unanswered gauge
feed_processor_unanswered 0
`)))
}

type discardSettlement struct{}

func (discardSettlement) Ack() error     { return nil }
func (discardSettlement) Requeue() error { return nil }
func (discardSettlement) Reject() error  { return nil }

func TestUnansweredGaugeDuringConcurrentSettlement(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	first := true
	cfg := handleX(func(fix.Message) (Result, error) {
		if first {
			first = false
			close(started)
			<-release
		}
		return Result{}, nil
	})
	cfg.Partitions, cfg.PartitionBuffer = 1, 1
	p := New(cfg)
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(p.Metrics()))
	gauge := func() float64 {
		families, err := registry.Gather()
		require.NoError(t, err)
		for _, family := range families {
			if family.GetName() == "feed_processor_unanswered" {
				return family.Metric[0].GetGauge().GetValue()
			}
		}
		t.Fatal("unanswered gauge is missing")
		return 0
	}
	m := tick(t, "XX01", 1, &answers{})
	m.Settler = discardSettlement{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	src := sourceFunc(func(ctx context.Context, deliver func(broker.Message)) error {
		for ctx.Err() == nil {
			deliver(m)
		}
		return nil
	})
	go func() {
		srcErr, outErr := p.run(ctx, src, &output{log: &answers{}})
		done <- errors.Join(srcErr, outErr)
	}()
	t.Cleanup(func() {
		cancel()
		close(release)
		require.NoError(t, <-done)
		assert.Zero(t, gauge())
	})
	<-started
	for range 2000 {
		require.GreaterOrEqual(t, gauge(), float64(0))
	}
}
