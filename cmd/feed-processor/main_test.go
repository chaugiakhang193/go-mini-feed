package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/config"
	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/internal/sim"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

// messages is a source that delivers a fixed list and ends.
type messages []broker.Message

func (m messages) Run(_ context.Context, deliver func(broker.Message)) error {
	for _, message := range m {
		deliver(message)
	}
	return nil
}

func (m messages) Close() error { return nil }

type acks struct {
	mu sync.Mutex
	n  int
}

func (a *acks) Ack() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.n++
	return nil
}
func (a *acks) Requeue() error { return nil }
func (a *acks) Reject() error  { return nil }

type published struct{ envelopes []broker.Envelope }

func (p *published) DeclareExchange(context.Context, string) error { return nil }
func (p *published) Sync(context.Context) error                    { return nil }
func (p *published) Close() error                                  { return nil }
func (p *published) Publish(_ context.Context, e broker.Envelope) error {
	p.envelopes = append(p.envelopes, e)
	return nil
}

// A definition, a book and a trade with the repository config become one quote
// and one trade on the exchanges and routing keys of the config.
func TestHandlersWithTheRepositoryConfig(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	in := sim.Instrument{Symbol: "AAA", SecurityID: "XX000000AAA1", RefPrice: 25000, High: 26750, Low: 23250}
	at := time.Date(2026, 3, 2, 2, 15, 30, 0, time.UTC)
	answers := &acks{}
	var src messages
	add := func(raw []byte, err error) {
		require.NoError(t, err)
		src = append(src, broker.Message{Body: raw, Settler: answers})
	}
	add(sim.SecurityDefinition(sim.Header{Seq: 1, SendingTime: at}, in))
	add(sim.OrderBook(sim.Header{Seq: 2, SendingTime: at}, in.SecurityID, at,
		[]sim.Level{{Price: 24950, Size: 100}}, []sim.Level{{Price: 25000, Size: 100}}))
	add(sim.Trade(sim.Header{Seq: 3, SendingTime: at}, in.SecurityID, at,
		sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000}))
	out := &published{}

	trackers := newTrackers(app, nil)
	p := processor.New(processor.Config{
		Partitions: len(trackers), PartitionBuffer: 10, DrainTimeout: 5 * time.Second,
		NewHandlers: func(i int) map[string]processor.Handler { return handlers(trackers[i]) },
	})

	require.NoError(t, p.Serve(context.Background(), src, nil, out))

	assert.Equal(t, 3, answers.n)
	assert.Equal(t, uint64(2), p.Stats().Published)
	require.Len(t, out.envelopes, 2)
	assert.Equal(t, "demo_bid_offer", out.envelopes[0].Exchange)
	assert.Equal(t, "demo_matched", out.envelopes[1].Exchange)
	assert.Equal(t, "main", out.envelopes[1].RoutingKey)
	var trade feed.Trade
	require.NoError(t, json.Unmarshal(out.envelopes[1].Body, &trade))
	assert.Equal(t, "AAA", trade.Symbol)
	assert.Equal(t, feed.SideBuy, trade.Side)
}

// A packet reaches the Tracker that has the record of its instrument.
func TestRestoreFollowsThePartitions(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	instruments, err := sim.Instruments(26, rand.New(rand.NewPCG(1, 0)))
	require.NoError(t, err)
	at := time.Date(2026, 3, 2, 2, 15, 30, 0, time.UTC)
	records := make(map[instrument.Key]instrument.Record)
	var src messages
	for _, in := range instruments {
		records[instrument.Key{SecurityID: in.SecurityID, Board: "MAIN"}] = instrument.Record{
			Definition: instrument.Definition{Symbol: in.Symbol, SentAt: at},
		}
		book, err := sim.OrderBook(sim.Header{Seq: 1, SendingTime: at}, in.SecurityID, at,
			[]sim.Level{{Price: in.Low, Size: 100}}, []sim.Level{{Price: in.High, Size: 100}})
		require.NoError(t, err)
		src = append(src, broker.Message{Body: book, Settler: &acks{}})
	}
	trackers := newTrackers(app, nil)
	p := processor.New(processor.Config{
		Partitions: len(trackers), PartitionBuffer: len(src), DrainTimeout: 5 * time.Second,
		NewHandlers: func(i int) map[string]processor.Handler { return handlers(trackers[i]) },
	})

	restore(trackers, records)
	require.NoError(t, p.Serve(t.Context(), src, nil, &published{}))

	assert.Equal(t, uint64(len(instruments)), p.Stats().Published)
	assert.Empty(t, p.Stats().Dropped)
}

// The wait for Redis comes after the connection to the broker. With both down
// the processor ends and does not wait.
func TestRunEndsWithoutTheBroker(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	down := ln.Addr().(*net.TCPAddr)
	require.NoError(t, ln.Close())
	env := &config.Env{
		RabbitMQHost: down.IP.String(), RabbitMQPort: down.Port, RabbitMQUser: "lab", RabbitMQPassword: "s3cr3t-value",
		RedisAddr: down.String(), RedisPassword: "s3cr3t-value",
	}
	var logged bytes.Buffer
	output := log.Writer()
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(output) })

	err = run(context.Background(), app, env, "127.0.0.1:0")

	require.ErrorContains(t, err, "dial "+down.String())
	assert.NotContains(t, logged.String(), "op=store_")
	assert.NotContains(t, err.Error()+logged.String(), "s3cr3t-value")
}
