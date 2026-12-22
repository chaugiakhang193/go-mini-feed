package multiplexer

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

// fakeBroker records the calls it gets. Its hooks make a call fail or wait.
type fakeBroker struct {
	mu          sync.Mutex
	calls       []string
	bodies      []string
	closes      int
	declareErrs int
	publishErr  error
	// release, when set, holds every Publish until it is closed. The context
	// of the call is ignored.
	release chan struct{}
	// waitForCtx holds every Publish until its context ends and returns the
	// context error.
	waitForCtx bool
}

func (f *fakeBroker) DeclareExchange(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "declare "+name)
	if f.declareErrs > 0 {
		f.declareErrs--
		return errors.New("declare refused")
	}
	return nil
}

func (f *fakeBroker) Sync(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "sync")
	return f.publishErr
}

func (f *fakeBroker) Publish(ctx context.Context, e broker.Envelope) error {
	f.mu.Lock()
	f.calls = append(f.calls, "publish "+e.Exchange)
	release, waitForCtx := f.release, f.waitForCtx
	f.mu.Unlock()
	if release != nil {
		<-release
	}
	if waitForCtx {
		<-ctx.Done()
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishErr != nil {
		return f.publishErr
	}
	f.bodies = append(f.bodies, string(e.Body))
	return nil
}

func (f *fakeBroker) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (f *fakeBroker) setPublishErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.publishErr = err
}

func (f *fakeBroker) snapshot() (calls, bodies []string, closes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...), append([]string(nil), f.bodies...), f.closes
}

func (f *fakeBroker) count(prefix string) int {
	calls, _, _ := f.snapshot()
	n := 0
	for _, c := range calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

// lockedClock is a fake clock that the test goroutine moves while the
// replica goroutine reads it.
type lockedClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *lockedClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *lockedClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

// captureLog sends the standard logger to a buffer until the test ends.
// Read the buffer only after Close, when no replica goroutine writes.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &buf
}

func envelope(exchange, body string) broker.Envelope {
	return broker.Envelope{Exchange: exchange, RoutingKey: "all", Body: []byte(body)}
}

func one(f *fakeBroker) []Replica {
	return []Replica{{Name: "r1", Broker: f}}
}

func closeWithin(t *testing.T, m *Multiplexer, limit time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- m.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		require.FailNow(t, "Close did not return", "limit %s", limit)
		return nil
	}
}

func stats(t *testing.T, m *Multiplexer) ReplicaStats {
	t.Helper()
	all := m.Stats()
	require.Len(t, all, 1)
	return all[0]
}

func TestPublishReturnsThePrimaryError(t *testing.T) {
	boom := errors.New("primary down")
	primary := &fakeBroker{publishErr: boom}
	replica := &fakeBroker{}
	m := New(primary, one(replica), Config{QueueSize: 4})

	err := m.Publish(context.Background(), envelope("x", "m1"))

	assert.ErrorIs(t, err, boom)
	require.NoError(t, closeWithin(t, m, 5*time.Second))
	calls, _, _ := replica.snapshot()
	assert.Empty(t, calls, "the replica copies only what the primary accepted")
	assert.Equal(t, ReplicaStats{Name: "r1"}, stats(t, m))
}

func TestSlowReplicaDoesNotBlockThePrimary(t *testing.T) {
	primary := &fakeBroker{}
	replica := &fakeBroker{release: make(chan struct{})}
	m := New(primary, one(replica), Config{QueueSize: 4})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(replica.release) }) }

	published := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var err error
		for i := range 10 {
			err = errors.Join(err, m.Publish(context.Background(), envelope("x", strconv.Itoa(i))))
		}
		published <- err
	}()
	// On failure the publishing goroutine may still be inside Publish. The
	// cleanup releases the replica, waits for that goroutine and only then
	// closes the multiplexer.
	t.Cleanup(func() {
		release()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
		m.Close()
	})

	// Nothing releases the replica before the 10 publishes return. They can
	// only return while the replica worker is held.
	select {
	case err := <-published:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Publish is blocked by the stuck replica")
	}
	_, heldBodies, _ := replica.snapshot()
	assert.Empty(t, heldBodies, "the replica is still held when the publishes return")
	release()
	require.NoError(t, closeWithin(t, m, 5*time.Second))

	_, primaryBodies, _ := primary.snapshot()
	assert.Len(t, primaryBodies, 10)
	s := stats(t, m)
	assert.Equal(t, uint64(10), s.Sent+s.Dropped)
	assert.GreaterOrEqual(t, s.Dropped, uint64(5))
}

func TestReplicaKeepsThePublishOrder(t *testing.T) {
	replica := &fakeBroker{}
	m := New(&fakeBroker{}, one(replica), Config{QueueSize: 1000})

	want := make([]string, 1000)
	for i := range want {
		want[i] = strconv.Itoa(i)
		require.NoError(t, m.Publish(context.Background(), envelope("x", want[i])))
	}
	require.NoError(t, closeWithin(t, m, 5*time.Second))

	_, got, _ := replica.snapshot()
	assert.Equal(t, want, got)
}

func TestReplicaDeclaresBeforeItsFirstPublish(t *testing.T) {
	t.Run("declared once before the first publish", func(t *testing.T) {
		replica := &fakeBroker{}
		m := New(&fakeBroker{}, one(replica), Config{QueueSize: 4})
		require.NoError(t, m.DeclareExchange(context.Background(), "x"))
		require.NoError(t, m.Publish(context.Background(), envelope("x", "m1")))
		require.NoError(t, m.Publish(context.Background(), envelope("x", "m2")))
		require.NoError(t, closeWithin(t, m, 5*time.Second))

		calls, _, _ := replica.snapshot()
		assert.Equal(t, []string{"declare x", "publish x", "publish x"}, calls)
	})
	t.Run("a failed declaration is tried again before the next publish", func(t *testing.T) {
		replica := &fakeBroker{declareErrs: 1}
		m := New(&fakeBroker{}, one(replica), Config{QueueSize: 4})
		require.NoError(t, m.DeclareExchange(context.Background(), "x"))
		require.NoError(t, m.Publish(context.Background(), envelope("x", "m1")))
		require.NoError(t, m.Publish(context.Background(), envelope("x", "m2")))
		require.NoError(t, closeWithin(t, m, 5*time.Second))

		calls, bodies, _ := replica.snapshot()
		assert.Equal(t, []string{"declare x", "declare x", "publish x"}, calls)
		assert.Equal(t, []string{"m2"}, bodies)
		s := stats(t, m)
		assert.Equal(t, uint64(1), s.Failed)
		assert.Equal(t, uint64(1), s.Sent)
	})
}

func TestBreakerSkipsAFailingReplica(t *testing.T) {
	logs := captureLog(t)
	replica := &fakeBroker{publishErr: errors.New("replica down")}
	clock := &lockedClock{at: time.Unix(1000, 0)}
	m := newWithClock(&fakeBroker{}, one(replica), Config{QueueSize: 32}, clock.now)

	for i := range 20 {
		require.NoError(t, m.Publish(context.Background(), envelope("x", strconv.Itoa(i))))
	}
	require.NoError(t, closeWithin(t, m, 5*time.Second))

	assert.Equal(t, 1, replica.count("declare "))
	assert.Equal(t, 5, replica.count("publish "))
	s := stats(t, m)
	assert.Equal(t, uint64(5), s.Failed)
	assert.Equal(t, uint64(15), s.Skipped)
	assert.Equal(t, 1, strings.Count(logs.String(), "WARN op=replica_breaker_open replica=r1 failures=5"))
}

func TestBreakerClosesWhenTheReplicaRecovers(t *testing.T) {
	logs := captureLog(t)
	replica := &fakeBroker{publishErr: errors.New("replica down")}
	clock := &lockedClock{at: time.Unix(1000, 0)}
	m := newWithClock(&fakeBroker{}, one(replica), Config{QueueSize: 32}, clock.now)
	for i := range 20 {
		require.NoError(t, m.Publish(context.Background(), envelope("x", strconv.Itoa(i))))
	}
	require.Eventually(t, func() bool {
		s := stats(t, m)
		return s.Failed+s.Skipped == 20
	}, 5*time.Second, time.Millisecond)

	replica.setPublishErr(nil)
	clock.advance(breakerCooldown)
	require.NoError(t, m.Publish(context.Background(), envelope("x", "back")))
	require.Eventually(t, func() bool { return stats(t, m).Sent == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, closeWithin(t, m, 5*time.Second))

	assert.Equal(t, 1, strings.Count(logs.String(), "op=replica_breaker_closed replica=r1 skipped=15"))
	_, bodies, _ := replica.snapshot()
	assert.Equal(t, []string{"back"}, bodies)
}

func TestReplicaPublishHasATimeout(t *testing.T) {
	replica := &fakeBroker{waitForCtx: true}
	m := New(&fakeBroker{}, one(replica), Config{QueueSize: 4, PublishTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { _ = m.Close() })

	require.NoError(t, m.Publish(context.Background(), envelope("x", "m1")))

	assert.Eventually(t, func() bool { return stats(t, m).Failed == 1 }, time.Second, time.Millisecond,
		"the replica publish did not give up within 1 s")
}

func TestCloseBoundsTheReplicaDrain(t *testing.T) {
	t.Parallel()
	primary := &fakeBroker{}
	replica := &fakeBroker{waitForCtx: true}
	// The publish timeout is longer than the test. Only the drain limit of
	// Close ends the wait.
	m := New(primary, one(replica), Config{QueueSize: 4, PublishTimeout: time.Minute})
	for i := range 3 {
		require.NoError(t, m.Publish(context.Background(), envelope("x", strconv.Itoa(i))))
	}

	start := time.Now()
	require.NoError(t, closeWithin(t, m, 5*time.Second))
	took := time.Since(start)

	assert.GreaterOrEqual(t, took, replicaDrainTimeout)
	assert.Less(t, took, replicaDrainTimeout+time.Second)
	s := stats(t, m)
	assert.Equal(t, uint64(3), s.Sent+s.Dropped+s.Failed)
	_, _, replicaCloses := replica.snapshot()
	_, _, primaryCloses := primary.snapshot()
	assert.Equal(t, 1, replicaCloses)
	assert.Equal(t, 1, primaryCloses)
}

func TestPublishAfterCloseFails(t *testing.T) {
	primary := &fakeBroker{}
	m := New(primary, one(&fakeBroker{}), Config{QueueSize: 4})
	require.NoError(t, closeWithin(t, m, 5*time.Second))

	err := m.Publish(context.Background(), envelope("x", "late"))

	assert.ErrorIs(t, err, ErrClosed)
	assert.Equal(t, 0, primary.count("publish "))
	assert.NoError(t, m.Close(), "a second Close does nothing")
}
