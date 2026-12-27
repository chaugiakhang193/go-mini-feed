package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/multicast"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// fakeBroker records what the gateway declares and publishes. Like amqp091,
// its Publish returns the context error before it does anything else when
// the context has ended.
type fakeBroker struct {
	mu         sync.Mutex
	declared   []string
	published  []broker.Envelope
	declareErr error
	publishErr error
	// refused is the body of the one envelope Publish returns an error for.
	refused string
	// syncs lists how many envelopes had been published at each Sync.
	syncs   []int
	syncErr error

	// release, when set, holds the first Publish until it is closed.
	release chan struct{}
	// untilCtx makes every Publish wait until its context ends.
	untilCtx bool
	// blocked is closed when a Publish starts to wait.
	blocked     chan struct{}
	blockedOnce sync.Once
}

func newFakeBroker() *fakeBroker {
	return &fakeBroker{blocked: make(chan struct{})}
}

func (f *fakeBroker) DeclareExchange(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.declared = append(f.declared, name)
	return f.declareErr
}

func (f *fakeBroker) Sync(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncs = append(f.syncs, len(f.published))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return f.syncErr
}

func (f *fakeBroker) Publish(ctx context.Context, e broker.Envelope) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if f.untilCtx {
		f.blockedOnce.Do(func() { close(f.blocked) })
		<-ctx.Done()
		return ctx.Err()
	}
	if f.release != nil {
		f.blockedOnce.Do(func() { close(f.blocked) })
		select {
		case <-f.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.publishErr != nil {
		return f.publishErr
	}
	if f.refused != "" && string(e.Body) == f.refused {
		return errors.New("broker refused " + f.refused)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, e)
	return nil
}

func (f *fakeBroker) Close() error { return nil }

func (f *fakeBroker) declaredNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.declared...)
}

func (f *fakeBroker) publishedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.published)
}

func (f *fakeBroker) publishedEnvelopes() []broker.Envelope {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]broker.Envelope(nil), f.published...)
}

// fakeSource sends its packets, then waits for the context or returns err.
type fakeSource struct {
	group   string
	packets []multicast.Packet
	err     error

	mu              sync.Mutex
	started         bool
	sent            int
	declaredAtStart int
	stopped         bool
	broker          *fakeBroker
	dropped         uint64
}

func (s *fakeSource) Group() string { return s.group }

func (s *fakeSource) Dropped() uint64 { return s.dropped }

func (s *fakeSource) Run(ctx context.Context, out chan<- multicast.Packet) error {
	s.mu.Lock()
	s.started = true
	if s.broker != nil {
		s.declaredAtStart = len(s.broker.declaredNames())
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.stopped = true
		s.mu.Unlock()
	}()
	for _, p := range s.packets {
		select {
		case out <- p:
			s.mu.Lock()
			s.sent++
			s.mu.Unlock()
		case <-ctx.Done():
			return nil
		}
	}
	if s.err != nil {
		return s.err
	}
	<-ctx.Done()
	return nil
}

func (s *fakeSource) hasStarted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

func (s *fakeSource) hasStopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

func packets(group, prefix string, n int) []multicast.Packet {
	ps := make([]multicast.Packet, n)
	for i := range ps {
		ps[i] = multicast.Packet{Group: group, Data: []byte(fmt.Sprintf("%s-%04d", prefix, i))}
	}
	return ps
}

type result struct {
	stats Stats
	err   error
}

func startRun(ctx context.Context, b broker.Broker, cfg Config, sources ...Source) <-chan result {
	done := make(chan result, 1)
	go func() {
		stats, err := Run(ctx, b, cfg, sources)
		done <- result{stats, err}
	}()
	return done
}

func finish(t *testing.T, done <-chan result) result {
	t.Helper()
	select {
	case res := <-done:
		return res
	case <-time.After(3 * time.Second):
		require.FailNow(t, "Run did not return")
		return result{}
	}
}

func waitForPublished(t *testing.T, b *fakeBroker, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return b.publishedCount() >= n }, 3*time.Second, time.Millisecond,
		"%d envelopes were not published", n)
}

func config(routes map[string]Route) Config {
	return Config{QueueSize: 64, DrainTimeout: time.Second, Routes: routes}
}

func TestRunPublishesEachGroupToItsRoute(t *testing.T) {
	b := newFakeBroker()
	a := &fakeSource{group: "a", packets: []multicast.Packet{{Group: "a", Data: []byte("a\x01\n1")}}}
	c := &fakeSource{group: "b", packets: []multicast.Packet{{Group: "b", Data: []byte("b2")}}}
	routes := map[string]Route{"a": {"ex1", "k1"}, "b": {"ex2", "k2"}}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(routes), a, c)

	waitForPublished(t, b, 2)
	cancel()
	res := finish(t, done)

	require.NoError(t, res.err)
	got := map[string]broker.Envelope{}
	for _, e := range b.publishedEnvelopes() {
		got[e.RoutingKey] = e
	}
	assert.Equal(t, broker.Envelope{Exchange: "ex1", RoutingKey: "k1", Body: []byte("a\x01\n1")}, got["k1"])
	assert.Equal(t, broker.Envelope{Exchange: "ex2", RoutingKey: "k2", Body: []byte("b2")}, got["k2"])
	assert.Equal(t, uint64(2), res.stats.Published)
}

func TestRunKeepsTheOrderOfEachGroup(t *testing.T) {
	b := newFakeBroker()
	a := &fakeSource{group: "a", packets: packets("a", "a", 1000)}
	c := &fakeSource{group: "b", packets: packets("b", "b", 1000)}
	cfg := config(map[string]Route{"a": {"ex", "a"}, "b": {"ex", "b"}})
	cfg.QueueSize = 16
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, cfg, a, c)

	waitForPublished(t, b, 2000)
	cancel()
	res := finish(t, done)

	require.NoError(t, res.err)
	var gotA, gotB []string
	for _, e := range b.publishedEnvelopes() {
		if e.RoutingKey == "a" {
			gotA = append(gotA, string(e.Body))
		} else {
			gotB = append(gotB, string(e.Body))
		}
	}
	for i := 0; i < 1000; i++ {
		require.Equal(t, fmt.Sprintf("a-%04d", i), gotA[i])
		require.Equal(t, fmt.Sprintf("b-%04d", i), gotB[i])
	}
	assert.Len(t, gotA, 1000)
	assert.Len(t, gotB, 1000)
}

func TestRunDeclaresEachExchangeOnceBeforeAnySource(t *testing.T) {
	b := newFakeBroker()
	routes := map[string]Route{"a": {"ex2", "k"}, "b": {"ex1", "k"}, "c": {"ex1", "k"}}
	sources := []*fakeSource{{group: "a", broker: b}, {group: "b", broker: b}, {group: "c", broker: b}}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(routes), sources[0], sources[1], sources[2])

	require.Eventually(t, func() bool {
		return sources[0].hasStarted() && sources[1].hasStarted() && sources[2].hasStarted()
	}, 3*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, finish(t, done).err)

	assert.Equal(t, []string{"ex1", "ex2"}, b.declaredNames())
	for _, s := range sources {
		assert.Equal(t, 2, s.declaredAtStart, "group %s started before both declarations", s.group)
	}
}

func TestRunStartsNoSourceWhenADeclareFails(t *testing.T) {
	b := newFakeBroker()
	boom := errors.New("precondition failed")
	b.declareErr = boom
	a := &fakeSource{group: "a"}
	routes := map[string]Route{"a": {"ex", "k"}}

	res := finish(t, startRun(context.Background(), b, config(routes), a))

	require.ErrorIs(t, res.err, boom)
	assert.Contains(t, res.err.Error(), "declare exchange ex")
	assert.False(t, a.hasStarted())
}

func TestRunRejectsAGroupWithoutARoute(t *testing.T) {
	b := newFakeBroker()
	a := &fakeSource{group: "a"}
	c := &fakeSource{group: "c"}
	routes := map[string]Route{"a": {"ex", "k"}}

	res := finish(t, startRun(context.Background(), b, config(routes), a, c))

	require.Error(t, res.err)
	assert.Contains(t, res.err.Error(), "group c has no route")
	assert.Empty(t, b.declaredNames())
	assert.False(t, a.hasStarted())
	assert.False(t, c.hasStarted())
}

func TestRunPublishesWhatIsQueuedAfterCancel(t *testing.T) {
	b := newFakeBroker()
	b.release = make(chan struct{})
	a := &fakeSource{group: "a", packets: packets("a", "a", 50)}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), a)
	waitBlocked(t, b)
	waitSent(t, a, len(a.packets))

	cancel()
	close(b.release)
	res := finish(t, done)

	require.NoError(t, res.err)
	assert.Equal(t, uint64(50), res.stats.Published)
	assert.Equal(t, uint64(0), res.stats.Unpublished)
	assert.Equal(t, uint64(50), res.stats.Packets["a"])
}

// 1200 packets wait behind a slow first publish. They go out in batches, each
// with one wait for the broker.
func TestRunSyncsOncePerBatch(t *testing.T) {
	b := newFakeBroker()
	b.release = make(chan struct{})
	a := &fakeSource{group: "a", packets: packets("a", "a", 1200)}
	cfg := config(map[string]Route{"a": {"ex", "k"}})
	cfg.QueueSize = 1200
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, cfg, a)
	waitBlocked(t, b)
	waitSent(t, a, len(a.packets))

	cancel()
	close(b.release)
	res := finish(t, done)

	require.NoError(t, res.err)
	assert.Equal(t, uint64(1200), res.stats.Published)
	assert.Equal(t, uint64(1200), res.stats.Packets["a"])
	assert.Equal(t, []int{500, 1000, 1200}, b.syncs)
}

// A packet the broker has not confirmed is not published.
func TestRunCountsAnUnconfirmedBatchAsUnpublished(t *testing.T) {
	b := newFakeBroker()
	b.syncErr = errors.New("give up 3 unconfirmed messages")
	a := &fakeSource{group: "a", packets: packets("a", "a", 3)}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), a)

	waitForPublished(t, b, 3)
	cancel()
	res := finish(t, done)

	assert.Zero(t, res.stats.Published)
	assert.Equal(t, uint64(3), res.stats.Unpublished)
}

// The packets around a refused one are still confirmed. Every packet is
// either published or unpublished.
func TestRunSyncsABatchWithARefusedPacket(t *testing.T) {
	b := newFakeBroker()
	b.release = make(chan struct{})
	b.refused = "a-0001"
	a := &fakeSource{group: "a", packets: packets("a", "a", 4)}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), a)
	waitBlocked(t, b)
	waitSent(t, a, len(a.packets))

	cancel()
	close(b.release)
	res := finish(t, done)

	require.NoError(t, res.err)
	assert.Equal(t, uint64(4), res.stats.Packets["a"])
	assert.Equal(t, uint64(3), res.stats.Published)
	assert.Equal(t, uint64(1), res.stats.Unpublished)
	assert.Equal(t, []int{3}, b.syncs)
}

// lateSource sends its packet after the stop has begun.
type lateSource struct {
	fakeSource
	delay time.Duration
}

func (s *lateSource) Run(ctx context.Context, out chan<- multicast.Packet) error {
	<-ctx.Done()
	time.Sleep(s.delay)
	out <- s.packets[0]
	return nil
}

// A source may have read a packet when the stop begins. The queue stays open
// until the source has returned.
func TestRunPublishesThePacketOfAStoppingSource(t *testing.T) {
	b := newFakeBroker()
	s := &lateSource{fakeSource{group: "a", packets: packets("a", "a", 1)}, 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	res := finish(t, startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), s))

	require.NoError(t, res.err)
	assert.Equal(t, uint64(1), res.stats.Published)
}

// The counts can be read while the publisher waits for the broker.
func TestMeterShowsARunningGateway(t *testing.T) {
	b := newFakeBroker()
	a := &fakeSource{group: "a", packets: packets("a", "a", 3), dropped: 9}
	idle := &fakeSource{group: "idle"}
	cfg := config(map[string]Route{"a": {"ex", "k"}, "idle": {"ex", "k"}})
	cfg.Meter = &Meter{}
	assert.Empty(t, scrape(t, cfg.Meter), "nothing to show before Run")
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, cfg, a, idle)

	require.Eventually(t, func() bool {
		return scrape(t, cfg.Meter)["feed_gateway_published_total"] == 3
	}, 5*time.Second, time.Millisecond)

	assert.Equal(t, map[string]float64{
		"feed_gateway_packets_total a":    3,
		"feed_gateway_packets_total idle": 0,
		"feed_gateway_dropped_total a":    9,
		"feed_gateway_dropped_total idle": 0,
		"feed_gateway_published_total":    3,
		"feed_gateway_unpublished_total":  0,
		"feed_gateway_queue_length":       0,
		"feed_gateway_queue_capacity":     float64(cfg.QueueSize),
	}, scrape(t, cfg.Meter))
	cancel()
	finish(t, done)
}

// scrape returns the values of m as "<name> <label value>".
func scrape(t *testing.T, m *Meter) map[string]float64 {
	t.Helper()
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(m.Metrics()))
	families, err := registry.Gather()
	require.NoError(t, err)
	values := make(map[string]float64)
	for _, f := range families {
		for _, metric := range f.GetMetric() {
			key := f.GetName()
			for _, l := range metric.GetLabel() {
				key += " " + l.GetValue()
			}
			values[key] = metric.GetCounter().GetValue() + metric.GetGauge().GetValue()
		}
	}
	return values
}

func TestRunGivesUpTheDrainAfterTheTimeout(t *testing.T) {
	b := newFakeBroker()
	b.untilCtx = true
	a := &fakeSource{group: "a", packets: packets("a", "a", 5)}
	cfg := config(map[string]Route{"a": {"ex", "k"}})
	cfg.DrainTimeout = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, cfg, a)
	waitBlocked(t, b)
	waitSent(t, a, len(a.packets))

	cancel()
	cancelled := time.Now()
	res := finish(t, done)

	require.NoError(t, res.err)
	assert.LessOrEqual(t, time.Since(cancelled), cfg.DrainTimeout+300*time.Millisecond)
	assert.Equal(t, uint64(0), res.stats.Published)
	assert.Equal(t, uint64(5), res.stats.Unpublished)
}

func TestRunStopsEverySourceWhenOneFails(t *testing.T) {
	b := newFakeBroker()
	healthy := &fakeSource{group: "a"}
	boom := errors.New("socket failed")
	broken := &fakeSource{group: "b", err: boom}
	routes := map[string]Route{"a": {"ex", "k"}, "b": {"ex", "k"}}

	res := finish(t, startRun(context.Background(), b, config(routes), healthy, broken))

	require.ErrorIs(t, res.err, boom)
	assert.True(t, healthy.hasStopped())
}

func TestRunReturnsTheErrorOfEverySource(t *testing.T) {
	first, second := errors.New("socket a failed"), errors.New("socket b failed")
	routes := map[string]Route{"a": {"ex", "k"}, "b": {"ex", "k"}}

	res := finish(t, startRun(context.Background(), newFakeBroker(), config(routes),
		&fakeSource{group: "a", err: first}, &fakeSource{group: "b", err: second}))

	assert.ErrorIs(t, res.err, first)
	assert.ErrorIs(t, res.err, second)
}

func TestRunCountsGroupsWithoutPackets(t *testing.T) {
	b := newFakeBroker()
	a := &fakeSource{group: "a", packets: packets("a", "a", 2)}
	idle := &fakeSource{group: "idle"}
	routes := map[string]Route{"a": {"ex", "k"}, "idle": {"ex", "k"}}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(routes), a, idle)

	waitForPublished(t, b, 2)
	cancel()
	res := finish(t, done)

	assert.Equal(t, map[string]uint64{"a": 2, "idle": 0}, res.stats.Packets)
}

func TestRunLogsTheFinalCounts(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	b := newFakeBroker()
	a := &fakeSource{group: "a", packets: packets("a", "a", 3)}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), a)

	waitForPublished(t, b, 3)
	cancel()
	finish(t, done)

	assert.Contains(t, out.String(), "op=gateway_stopped packets.a=3 published=3 unpublished=0 stop_ms=")
}

func TestRunLogsAnAbandonedPublishOnce(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	b := newFakeBroker()
	b.publishErr = errors.New("broker refused")
	a := &fakeSource{group: "a", packets: packets("a", "a", 4)}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"a": {"ex", "k"}}), a)

	require.Eventually(t, func() bool { return a.hasStarted() }, 3*time.Second, time.Millisecond)
	waitSent(t, a, len(a.packets))
	cancel()
	res := finish(t, done)

	assert.Equal(t, uint64(4), res.stats.Unpublished)
	assert.Equal(t, 1, strings.Count(out.String(), "WARN op=publish_abandoned err=broker refused"))
}

func TestRunReportsDroppedPackets(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	b := newFakeBroker()
	g := &fakeSource{group: "g", dropped: 7}
	ctx, cancel := context.WithCancel(context.Background())
	done := startRun(ctx, b, config(map[string]Route{"g": {"ex", "k"}}), g)

	require.Eventually(t, g.hasStarted, 3*time.Second, time.Millisecond)
	cancel()
	res := finish(t, done)

	assert.Equal(t, map[string]uint64{"g": 7}, res.stats.Dropped)
	assert.Regexp(t, `op=gateway_stopped .* dropped=7\n`, out.String())
}

func TestWarnFullLogsTheFirstDropOfEachGroupOnce(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(io.Discard) })
	full := make(map[string]bool)

	warnFull(full, map[string]uint64{"a": 0, "b": 3})
	warnFull(full, map[string]uint64{"a": 2, "b": 9})

	assert.Equal(t, 1, strings.Count(out.String(), "WARN op=queue_full group=b dropped=3"))
	assert.Equal(t, 1, strings.Count(out.String(), "WARN op=queue_full group=a dropped=2"))
	assert.Equal(t, 2, strings.Count(out.String(), "op=queue_full"))
}

func TestFormatCountsKeepsGroupsApartFromFixedKeys(t *testing.T) {
	got := formatCounts(map[string]uint64{"op": 0, "price": 3})

	assert.Equal(t, "packets.op=0 packets.price=3", got)
}

func waitBlocked(t *testing.T, b *fakeBroker) {
	t.Helper()
	select {
	case <-b.blocked:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "Publish never started to wait")
	}
}

// waitSent waits until s has put n packets into the channel. A cancel before
// that would make the source drop the packets it has not sent.
func waitSent(t *testing.T, s *fakeSource, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.sent >= n
	}, 3*time.Second, time.Millisecond, "the source did not send %d packets", n)
}
