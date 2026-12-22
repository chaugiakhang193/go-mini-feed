package processor

import (
	"context"
	"errors"
	"strings"
	"testing"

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
		default:
			return Result{}, errors.New("no price")
		}
	}))
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		for seq := 1; seq <= 3; seq++ {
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
feed_processor_outcomes_total{outcome="rejected"} 1
feed_processor_outcomes_total{outcome="requeued"} 0
feed_processor_outcomes_total{outcome="unsettled"} 0
# HELP feed_processor_published_total Outputs the broker has confirmed.
# TYPE feed_processor_published_total counter
feed_processor_published_total 2
# HELP feed_processor_received_total Messages received from the input queue.
# TYPE feed_processor_received_total counter
feed_processor_received_total 3
# HELP feed_processor_skipped_total Acknowledged messages of a type without a handler.
# TYPE feed_processor_skipped_total counter
feed_processor_skipped_total 0
# HELP feed_processor_unanswered Messages in the partitions or waiting for a confirm.
# TYPE feed_processor_unanswered gauge
feed_processor_unanswered 0
`)))
}
