package processor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/partition"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// answers records what the processor told the broker, in order, as
// "<answer> <key>#<seq>".
type answers struct {
	mu   sync.Mutex
	list []string
	err  error
	// jitter makes some answers slow. Workers then overtake each other.
	jitter bool
	// hold, when set, blocks every Ack until it is closed.
	hold    chan struct{}
	holding chan struct{}
	once    sync.Once
}

func (a *answers) add(answer, id string) error {
	if a.hold != nil && answer == "ack" {
		a.once.Do(func() { close(a.holding) })
		<-a.hold
	}
	if a.jitter && rand.IntN(10) == 0 {
		time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return a.err
	}
	a.list = append(a.list, answer+" "+id)
	return nil
}

type settler struct {
	id  string
	log *answers
}

func (s settler) Ack() error     { return s.log.add("ack", s.id) }
func (s settler) Requeue() error { return s.log.add("requeue", s.id) }
func (s settler) Reject() error  { return s.log.add("reject", s.id) }

// queue is a Source with a fixed list of messages. After the last one it
// returns err, or waits for ctx when err is nil.
type queue struct {
	messages []broker.Message
	err      error
	sent     chan struct{}
}

func (q *queue) Run(ctx context.Context, deliver func(broker.Message)) error {
	for _, m := range q.messages {
		deliver(m)
	}
	if q.sent != nil {
		close(q.sent)
	}
	if q.err != nil {
		return q.err
	}
	<-ctx.Done()
	return nil
}

// tick builds a 35=X packet of the instrument id with the given sequence
// number.
func tick(t *testing.T, id string, seq int, a *answers) broker.Message {
	t.Helper()
	body, err := fix.Encode("X", []fix.Field{
		{Tag: fix.TagMsgSeqNum, Value: strconv.Itoa(seq)},
		{Tag: fix.TagSecurityID, Value: id},
	})
	require.NoError(t, err)
	return broker.Message{Body: body, Settler: settler{fmt.Sprintf("%s#%d", id, seq), a}}
}

func config() Config {
	return Config{
		Partitions:      4,
		PartitionBuffer: 1000,
		DrainTimeout:    5 * time.Second,
		NewHandlers:     func(int) map[string]Handler { return nil },
	}
}

// handleX returns a config whose handler for 35=X is h.
func handleX(h Handler) Config {
	cfg := config()
	cfg.NewHandlers = func(int) map[string]Handler { return map[string]Handler{"X": h} }
	return cfg
}

// output is a broker.Broker that records into the same log as the answers, as
// "publish <body>" and "sync ". It has no lock. The race detector reports two
// publishes at the same time.
type output struct {
	log     *answers
	err     error
	syncErr error
	calls   int
	// syncDelay is how long the broker takes for its confirms.
	syncDelay time.Duration
}

func (o *output) DeclareExchange(context.Context, string) error { return nil }
func (o *output) Close() error                                  { return nil }

func (o *output) Sync(ctx context.Context) error {
	time.Sleep(o.syncDelay)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if o.syncErr != nil {
		return o.syncErr
	}
	return o.log.add("sync", "")
}

func (o *output) Publish(ctx context.Context, e broker.Envelope) error {
	o.calls++
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if o.err != nil {
		return o.err
	}
	return o.log.add("publish", string(e.Body))
}

// runOnce handles the messages of one source.
func runOnce(ctx context.Context, src Source, out broker.Broker, cfg Config) (Stats, error) {
	p := New(cfg)
	srcErr, outErr := p.run(ctx, src, out)
	return p.Stats(), errors.Join(srcErr, outErr)
}

// runUntilSent runs the processor and ends its context once every message has
// been delivered.
func runUntilSent(t *testing.T, q *queue, cfg Config) (Stats, error) {
	t.Helper()
	q.sent = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-q.sent
		cancel()
	}()
	return runOnce(ctx, q, &output{log: &answers{}}, cfg)
}

func checkSum(t *testing.T, s Stats) {
	t.Helper()
	assert.Equal(t, s.Received, s.Acked+s.Requeued+s.Rejected+s.Unsettled, "messages without an outcome: %+v", s)
}

func TestRunAcksEachInstrumentInOrder(t *testing.T) {
	a := &answers{jitter: true}
	q := &queue{}
	// An odd number of instruments keeps the message count and the partition
	// count out of step.
	const instruments, perInstrument = 13, 50
	for seq := range perInstrument {
		for i := range instruments {
			q.messages = append(q.messages, tick(t, fmt.Sprintf("XX%02d", i), seq, a))
		}
	}

	stats, err := runUntilSent(t, q, config())

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, uint64(instruments*perInstrument), stats.Acked, "the drain handles what is queued")
	assert.Equal(t, map[string]uint64{"X": instruments * perInstrument}, stats.Types)
	next := make(map[string]int)
	for _, line := range a.list {
		var id string
		var seq int
		_, err := fmt.Sscanf(line, "ack %4s#%d", &id, &seq)
		require.NoError(t, err, line)
		require.Equal(t, next[id], seq, "%s is out of order", id)
		next[id]++
	}
}

// A message that is not FIX is rejected once. The messages behind it on the
// same partition are handled.
func TestRunRejectsWhatItCannotDecode(t *testing.T) {
	a := &answers{}
	good := tick(t, "XX01", 1, a)
	bad := broker.Message{Body: bytes.Replace(good.Body, []byte("34=1"), []byte("34=2"), 1), Settler: settler{"bad", a}}
	cfg := config()
	cfg.Partitions = 1

	stats, err := runUntilSent(t, &queue{messages: []broker.Message{bad, good}}, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, []string{"reject bad", "ack XX01#1"}, a.list)
	assert.Equal(t, uint64(1), stats.Rejected)
}

// The runtime can be told to report panic(nil) as no panic at all. The message
// still has to be rejected.
func TestCallReportsAPanicWithoutAValue(t *testing.T) {
	for _, setting := range []string{"panicnil=0", "panicnil=1"} {
		t.Run(setting, func(t *testing.T) {
			t.Setenv("GODEBUG", setting)

			_, err := call(func(fix.Message) (Result, error) { panic(nil) }, fix.Message{})

			var failure *panicError
			require.ErrorAs(t, err, &failure)
			assert.NotEmpty(t, failure.stack)
		})
	}
}

// A handler that panics loses its message, not the process. The messages behind
// it on the same partition are handled, and the stack is logged once.
func TestRunRejectsAMessageWhoseHandlerPanics(t *testing.T) {
	var logged bytes.Buffer
	writer := log.Writer()
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(writer) })
	a := &answers{}
	cfg := handleX(func(msg fix.Message) (Result, error) {
		if seq, _ := msg.Get(fix.TagMsgSeqNum); seq == "2" || seq == "3" {
			var levels []int
			_ = levels[len(seq)]
		}
		return Result{}, nil
	})
	cfg.Partitions = 1
	q := &queue{}
	for seq := 1; seq <= 4; seq++ {
		q.messages = append(q.messages, tick(t, "XX01", seq, a))
	}

	stats, err := runUntilSent(t, q, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, []string{"ack XX01#1", "reject XX01#2", "reject XX01#3", "ack XX01#4"}, a.list)
	assert.Equal(t, uint64(2), stats.Rejected)
	assert.Equal(t, map[string]uint64{"X": 2}, stats.Panicked)
	assert.Equal(t, 1, strings.Count(logged.String(), "op=handler_panic type=X security_id=XX01 err=runtime error: index out of range"))
	assert.Contains(t, logged.String(), "TestRunRejectsAMessageWhoseHandlerPanics.func", "the stack names the handler")
}

// The worker holds the first message and one more fits in the buffer. The
// third goes back to the broker while the source keeps running.
func TestRunRequeuesWhenAPartitionIsFull(t *testing.T) {
	a := &answers{hold: make(chan struct{}), holding: make(chan struct{})}
	cfg := config()
	cfg.PartitionBuffer = 1
	first, rest := tick(t, "XX01", 1, a), []broker.Message{tick(t, "XX01", 2, a), tick(t, "XX01", 3, a)}
	src := sourceFunc(func(ctx context.Context, deliver func(broker.Message)) error {
		deliver(first)
		<-a.holding
		for _, m := range rest {
			deliver(m)
		}
		close(a.hold)
		return nil
	})

	stats, err := runOnce(context.Background(), src, &output{log: &answers{}}, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.ElementsMatch(t, []string{"requeue XX01#3", "ack XX01#1", "ack XX01#2"}, a.list)
	assert.Equal(t, uint64(1), stats.Requeued)
}

type sourceFunc func(ctx context.Context, deliver func(broker.Message)) error

func (f sourceFunc) Run(ctx context.Context, deliver func(broker.Message)) error {
	return f(ctx, deliver)
}

// A worker that is stuck cannot hold up the stop for longer than the drain
// timeout once it comes back. What is queued behind it stays with the broker.
func TestRunLeavesTheRestAfterTheDrainTimeout(t *testing.T) {
	a := &answers{hold: make(chan struct{}), holding: make(chan struct{})}
	q := &queue{messages: []broker.Message{tick(t, "XX01", 1, a), tick(t, "XX01", 2, a), tick(t, "XX01", 3, a)}}
	cfg := config()
	cfg.DrainTimeout = 20 * time.Millisecond
	time.AfterFunc(200*time.Millisecond, func() { close(a.hold) })

	stats, err := runUntilSent(t, q, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, []string{"ack XX01#1"}, a.list)
	assert.Equal(t, uint64(2), stats.Unsettled)
}

func TestRunReturnsTheErrorOfTheSource(t *testing.T) {
	lost := errors.New("connection lost")

	stats, err := runOnce(context.Background(), &queue{messages: []broker.Message{tick(t, "XX01", 1, &answers{})}, err: lost}, &output{log: &answers{}}, config())

	assert.ErrorIs(t, err, lost)
	checkSum(t, stats)
}

func TestRunCountsAnAnswerThatWasNotSentAsUnsettled(t *testing.T) {
	a := &answers{err: errors.New("channel closed")}

	stats, err := runUntilSent(t, &queue{messages: []broker.Message{tick(t, "XX01", 1, a)}}, config())

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, uint64(1), stats.Unsettled)
}

func TestRunCountsSkippedAndDroppedOnlyAfterAck(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "skipped", cfg: config()},
		{name: "dropped", cfg: handleX(func(fix.Message) (Result, error) {
			return Result{Dropped: "no_definition"}, nil
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &answers{err: errors.New("channel closed")}
			m := tick(t, "XX01", 1, a)
			src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
				deliver(m)
				return nil
			})
			stats, err := runOnce(context.Background(), src, &output{log: &answers{}}, tc.cfg)
			require.NoError(t, err)
			assert.Equal(t, uint64(1), stats.Unsettled)
			assert.Zero(t, stats.Acked)
			assert.Zero(t, stats.Skipped)
			assert.Empty(t, stats.Dropped)
		})
	}
}

// A message is acknowledged after the broker has confirmed all of its outputs.
func TestRunAcksWhatTheBrokerHasConfirmed(t *testing.T) {
	a := &answers{}
	cfg := handleX(func(msg fix.Message) (Result, error) {
		seq, _ := msg.Get(fix.TagMsgSeqNum)
		return Result{Outputs: []broker.Envelope{{Body: []byte("one of " + seq)}, {Body: []byte("two of " + seq)}}}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		deliver(tick(t, "XX01", 1, a))
		deliver(tick(t, "XX01", 2, a))
		cancel()
		return nil
	})

	stats, err := runOnce(ctx, src, &output{log: a}, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.Equal(t, uint64(4), stats.Published)
	// How many messages share a sync depends on the timing.
	published, confirmed := map[string]bool{}, map[string]bool{}
	for _, line := range a.list {
		switch kind, id, _ := strings.Cut(line, " "); kind {
		case "publish":
			published[id] = true
		case "sync":
			maps.Copy(confirmed, published)
		case "ack":
			_, seq, _ := strings.Cut(id, "#")
			assert.True(t, confirmed["one of "+seq] && confirmed["two of "+seq], "%s too early in %q", line, a.list)
		}
	}
	assert.Subset(t, a.list, []string{"ack XX01#1", "ack XX01#2"})
}

// The broker takes 20 ms for the first confirm. The messages that are handled
// meanwhile share the next ones.
func TestRunConfirmsInBatches(t *testing.T) {
	a := &answers{}
	cfg := handleX(func(fix.Message) (Result, error) {
		return Result{Outputs: []broker.Envelope{{}}}, nil
	})
	cfg.PartitionBuffer = 1201
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		for i := range 1201 {
			deliver(tick(t, "XX01", i, a))
		}
		return nil
	})

	stats, err := runOnce(context.Background(), src, &output{log: a, syncDelay: 20 * time.Millisecond}, cfg)

	require.NoError(t, err)
	assert.Equal(t, uint64(1201), stats.Acked)
	syncs := 0
	for _, line := range a.list {
		if line == "sync " {
			syncs++
		}
	}
	assert.Less(t, syncs, 100)
}

// The messages of one instrument that share a confirm are published in queue
// order. The broker takes 100 ms for its confirms, and messages 2 to 20
// queue up behind the first.
func TestRunPublishesABatchInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &answers{}
		cfg := handleX(func(msg fix.Message) (Result, error) {
			seq, _ := msg.Get(fix.TagMsgSeqNum)
			return Result{Outputs: []broker.Envelope{{Body: []byte(seq)}}}, nil
		})
		src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
			for seq := 1; seq <= 20; seq++ {
				deliver(tick(t, "XX01", seq, a))
				synctest.Wait()
			}
			return nil
		})

		_, err := runOnce(t.Context(), src, &output{log: a, syncDelay: 100 * time.Millisecond}, cfg)

		require.NoError(t, err)
		want := []string{"publish 1", "sync ", "ack XX01#1"}
		for seq := 2; seq <= 20; seq++ {
			want = append(want, fmt.Sprintf("publish %d", seq))
		}
		want = append(want, "sync ")
		for seq := 2; seq <= 20; seq++ {
			want = append(want, fmt.Sprintf("ack XX01#%d", seq))
		}
		assert.Equal(t, want, a.list)
	})
}

// A stop is not an error, even when the broker is silent for the whole drain.
// Message 1 waits for its confirm, and messages 2 and 3 form the next batch.
func TestRunLeavesUnconfirmedMessagesAfterTheDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &answers{}
		cfg := handleX(func(fix.Message) (Result, error) {
			return Result{Outputs: []broker.Envelope{{Body: []byte("x")}}}, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
			for seq := 1; seq <= 3; seq++ {
				deliver(tick(t, "XX01", seq, a))
				synctest.Wait()
			}
			cancel()
			return nil
		})

		stats, err := runOnce(ctx, src, &output{log: a, syncDelay: 2 * cfg.DrainTimeout}, cfg)

		require.NoError(t, err)
		checkSum(t, stats)
		assert.Equal(t, uint64(3), stats.Unsettled)
		assert.Zero(t, stats.Published)
		assert.Equal(t, []string{"publish x"}, a.list)
	})
}

// Sync opens a lost connection again. An output without messages calls it
// every second.
func TestRunChecksAnIdleOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &answers{}
		ctx, cancel := context.WithTimeout(t.Context(), 3*idleSync+idleSync/2)
		defer cancel()

		_, err := runOnce(ctx, &queue{}, &output{log: a}, config())

		require.NoError(t, err)
		assert.Equal(t, []string{"sync ", "sync ", "sync "}, a.list)
	})
}

func TestRunStopsWhenAnIdleOutputIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		refused := errors.New("access refused")

		_, err := runOnce(ctx, &queue{}, &output{log: &answers{}, syncErr: refused}, config())

		assert.ErrorIs(t, err, refused)
		assert.NoError(t, ctx.Err(), "Run waited for its context")
	})
}

// The outputs of all partitions go through one broker that has no lock.
func TestRunPublishesFromOneGoroutine(t *testing.T) {
	a := &answers{}
	cfg := handleX(func(fix.Message) (Result, error) {
		return Result{Outputs: []broker.Envelope{{Body: []byte("x")}}}, nil
	})
	const n = 400
	out := &output{log: a}
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		for i := range n {
			deliver(tick(t, fmt.Sprintf("XX%02d", i%16), i, a))
		}
		return nil
	})

	stats, err := runOnce(context.Background(), src, out, cfg)

	require.NoError(t, err)
	assert.Equal(t, uint64(n), stats.Published)
	assert.Equal(t, n, out.calls)
}

// The queue would bring a refused output back forever.
func TestRunStopsWhenAnOutputIsRefused(t *testing.T) {
	a := &answers{}
	refused := errors.New("access refused")
	cfg := handleX(func(fix.Message) (Result, error) {
		return Result{Outputs: []broker.Envelope{{Exchange: "trades"}}}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stats, err := runOnce(ctx, &queue{messages: []broker.Message{tick(t, "XX01", 1, a), tick(t, "XX01", 2, a)}}, &output{err: refused}, cfg)

	assert.ErrorIs(t, err, refused)
	assert.ErrorContains(t, err, "publish to trades")
	require.NoError(t, ctx.Err(), "Run waited for its context")
	checkSum(t, stats)
	assert.Equal(t, uint64(2), stats.Unsettled)
	assert.Empty(t, a.list, "the messages stay in the queue")
}

// refuseOnce refuses the first publish and takes the ones after it.
type refuseOnce struct {
	*output
	refusal error
}

func (o *refuseOnce) Publish(ctx context.Context, e broker.Envelope) error {
	if err := o.refusal; err != nil {
		o.refusal = nil
		return err
	}
	return o.output.Publish(ctx, e)
}

// A message that overtakes a refused one breaks the order of its instrument.
func TestRunPublishesNothingAfterARefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &answers{}
		refused := errors.New("access refused")
		cfg := handleX(func(msg fix.Message) (Result, error) {
			seq, _ := msg.Get(fix.TagMsgSeqNum)
			return Result{Outputs: []broker.Envelope{{Body: []byte(seq)}, {Body: []byte(seq)}}}, nil
		})
		src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
			deliver(tick(t, "XX01", 1, a))
			synctest.Wait()
			deliver(tick(t, "XX01", 2, a))
			return nil
		})

		stats, err := runOnce(t.Context(), src, &refuseOnce{output: &output{log: a}, refusal: refused}, cfg)

		assert.ErrorIs(t, err, refused)
		assert.Empty(t, a.list)
		assert.Equal(t, uint64(2), stats.Unsettled)
	})
}

// Every partition has handlers of its own, and they share no state with those
// of another partition.
func TestRunUsesTheHandlersOfThePartition(t *testing.T) {
	cfg := config()
	cfg.NewHandlers = func(i int) map[string]Handler {
		return map[string]Handler{"X": func(fix.Message) (Result, error) {
			return Result{Dropped: strconv.Itoa(i)}, nil
		}}
	}
	q, want := &queue{}, map[string]uint64{}
	for i := range 15 {
		id := fmt.Sprintf("XX%02d", i)
		q.messages = append(q.messages, tick(t, id, 1, &answers{}))
		want[strconv.Itoa(partition.Index([]byte(id), cfg.Partitions))]++
	}

	stats, err := runUntilSent(t, q, cfg)

	require.NoError(t, err)
	require.Len(t, want, cfg.Partitions, "the instruments cover every partition")
	assert.Equal(t, want, stats.Dropped)
}

// Without a confirm the messages may be lost, and they stay in the queue.
func TestRunStopsWhenTheOutputIsNotConfirmed(t *testing.T) {
	a := &answers{}
	lost := errors.New("give up 1 unconfirmed messages")
	cfg := handleX(func(fix.Message) (Result, error) {
		return Result{Outputs: []broker.Envelope{{Exchange: "trades"}}}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stats, err := runOnce(ctx, &queue{messages: []broker.Message{tick(t, "XX01", 1, a)}}, &output{log: a, syncErr: lost}, cfg)

	assert.ErrorIs(t, err, lost)
	require.NoError(t, ctx.Err(), "Run waited for its context")
	assert.Equal(t, uint64(1), stats.Unsettled)
	assert.Zero(t, stats.Published)
	assert.Equal(t, []string{"publish "}, a.list)
}

// The handler has counted the message. Its output has to go out although the
// answer for the message cannot.
func TestRunPublishesWhatWasHandledWhenTheSourceFails(t *testing.T) {
	a := &answers{}
	inHandler, release := make(chan struct{}), make(chan struct{})
	cfg := handleX(func(msg fix.Message) (Result, error) {
		seq, _ := msg.Get(fix.TagMsgSeqNum)
		if seq == "1" {
			close(inHandler)
			<-release
		}
		return Result{Outputs: []broker.Envelope{{Body: []byte(seq)}}}, nil
	})
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		deliver(tick(t, "XX01", 1, a))
		deliver(tick(t, "XX01", 2, a))
		<-inHandler
		time.AfterFunc(50*time.Millisecond, func() { close(release) })
		return errors.New("connection lost")
	})

	stats, err := runOnce(context.Background(), src, &output{log: a}, cfg)

	assert.ErrorContains(t, err, "connection lost")
	assert.Equal(t, []string{"publish 1", "sync ", "ack XX01#1"}, a.list)
	assert.Equal(t, uint64(1), stats.Unsettled, "message 2 was never handled")
}

// A refusal while the queued messages are drained is still an error.
func TestRunReportsARefusalDuringTheDrain(t *testing.T) {
	refused := errors.New("access refused")
	ctx, cancel := context.WithCancel(context.Background())
	cfg := handleX(func(fix.Message) (Result, error) {
		<-ctx.Done()
		return Result{Outputs: []broker.Envelope{{Exchange: "trades"}}}, nil
	})
	src := &queue{messages: []broker.Message{tick(t, "XX01", 1, &answers{})}, sent: make(chan struct{})}
	go func() {
		<-src.sent
		cancel()
	}()

	_, err := runOnce(ctx, src, &output{err: refused}, cfg)

	assert.ErrorIs(t, err, refused)
}

func TestRunCountsWhatHasNoOutput(t *testing.T) {
	a := &answers{}
	cfg := handleX(func(msg fix.Message) (Result, error) {
		switch seq, _ := msg.Get(fix.TagMsgSeqNum); seq {
		case "1":
			return Result{Dropped: "no_definition"}, nil
		case "2":
			return Result{}, errors.New("tag 270 is missing")
		default:
			return Result{}, nil
		}
	})
	heartbeat, err := fix.Encode("0", nil)
	require.NoError(t, err)
	q := &queue{messages: []broker.Message{
		tick(t, "XX01", 1, a), tick(t, "XX01", 2, a), tick(t, "XX01", 3, a),
		{Body: heartbeat, Settler: settler{"heartbeat", a}},
	}}

	stats, err := runUntilSent(t, q, cfg)

	require.NoError(t, err)
	checkSum(t, stats)
	assert.ElementsMatch(t, []string{"ack XX01#1", "reject XX01#2", "ack XX01#3", "ack heartbeat"}, a.list)
	assert.Equal(t, map[string]uint64{"no_definition": 1}, stats.Dropped)
	assert.Equal(t, uint64(1), stats.Skipped)
	assert.Equal(t, uint64(1), stats.Rejected)
}

func TestStatsStringSortsTheNames(t *testing.T) {
	s := Stats{
		Received: 6, Acked: 3, Requeued: 1, Rejected: 1, Unsettled: 1, Published: 2, Skipped: 1,
		Dropped: map[string]uint64{"b": 1, "a": 2}, Panicked: map[string]uint64{"X": 1}, Types: map[string]uint64{"d": 1, "X": 2},
	}

	assert.Equal(t, "received=6 acked=3 requeued=1 rejected=1 unsettled=1 published=2 skipped=1"+
		" dropped.a=2 dropped.b=1 panic.X=1 type.X=2 type.d=1", s.String())
}
