package processor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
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
	return Config{Partitions: 4, PartitionBuffer: 1000, DrainTimeout: 5 * time.Second}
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
	return Run(ctx, q, cfg)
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

	stats, err := Run(context.Background(), src, cfg)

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

	stats, err := Run(context.Background(), &queue{messages: []broker.Message{tick(t, "XX01", 1, &answers{})}, err: lost}, config())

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

func TestStatsStringSortsTheTypes(t *testing.T) {
	s := Stats{Received: 6, Acked: 3, Requeued: 1, Rejected: 1, Unsettled: 1, Types: map[string]uint64{"d": 1, "X": 2}}

	assert.Equal(t, "received=6 acked=3 requeued=1 rejected=1 unsettled=1 type.X=2 type.d=1", s.String())
}
