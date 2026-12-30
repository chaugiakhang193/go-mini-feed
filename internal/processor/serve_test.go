package processor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
)

// connection is a queue that logs its Close as "close <name>".
type connection struct {
	queue
	name string
	log  *answers
}

func (c *connection) Close() error { return c.log.add("close", c.name) }

func newConnection(name string, a *answers, err error, messages ...broker.Message) *connection {
	return &connection{queue: queue{messages: messages, err: err}, name: name, log: a}
}

func noRedial(context.Context) (Connection, error) {
	return nil, errors.New("unexpected redial")
}

// The first connection breaks while message 1 is in its handler and message 2
// waits. The broker delivers both again on the second one.
func TestServeGoesOnWithTheNextSource(t *testing.T) {
	a := &answers{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := config()
	cfg.Partitions = 1
	created, calls := 0, 0
	inHandler := make(chan struct{})
	cfg.NewHandlers = func(int) map[string]Handler {
		created++
		return map[string]Handler{"X": func(msg fix.Message) (Result, error) {
			calls++
			if calls == 1 {
				close(inHandler)
				time.Sleep(50 * time.Millisecond)
			}
			seq, _ := msg.Get(fix.TagMsgSeqNum)
			return Result{Outputs: []broker.Envelope{{Body: fmt.Appendf(nil, "message %s call %d", seq, calls)}}}, nil
		}}
	}
	first := newConnection("first", a, nil)
	broken := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		deliver(tick(t, "XX01", 1, &answers{err: errors.New("channel closed")}))
		deliver(tick(t, "XX01", 2, &answers{err: errors.New("channel closed")}))
		<-inHandler
		return errors.New("connection lost")
	})
	second := newConnection("second", a, nil, tick(t, "XX01", 1, a), tick(t, "XX01", 2, a))
	redials := 0

	p := New(cfg)
	go func() {
		for p.Stats().Acked < 2 && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	err := p.Serve(ctx, struct {
		Source
		closer
	}{broken, closer{first.Close}}, func(context.Context) (Connection, error) {
		redials++
		a.add("redial", "")
		return second, nil
	}, &output{log: a})

	require.NoError(t, err)
	assert.Equal(t, 1, redials)
	assert.Equal(t, 1, created, "the handlers keep their state")
	stats := p.Stats()
	checkSum(t, stats)
	assert.Equal(t, uint64(4), stats.Received)
	assert.Equal(t, uint64(2), stats.Unsettled)
	assert.Equal(t, []string{"publish message 1 call 1", "sync ", "close first", "redial "}, a.list[:4],
		"message 2 is skipped, and the old source is finished before the new one starts")
	assert.Equal(t, "close second", a.list[len(a.list)-1])
	assert.Contains(t, a.list, "publish message 1 call 2")
	assert.Contains(t, a.list, "publish message 2 call 3")
}

type closer struct{ close func() error }

func (c closer) Close() error { return c.close() }

func TestServeReturnsWhenTheRedialIsRefused(t *testing.T) {
	a := &answers{}
	refused := errors.New("access refused")

	err := New(config()).Serve(context.Background(), newConnection("first", a, errors.New("connection lost")),
		func(context.Context) (Connection, error) { return nil, refused }, &output{log: a})

	assert.ErrorIs(t, err, refused)
	assert.Equal(t, []string{"close first"}, a.list)
}

// The broker is away when the stop is requested. That is no failure of the
// processor, and the messages are safe.
func TestServeDoesNotRedialAfterTheContextHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	src := sourceFunc(func(context.Context, func(broker.Message)) error {
		cancel()
		return errors.New("connection lost")
	})
	redials := 0

	err := New(config()).Serve(ctx, struct {
		Source
		closer
	}{src, closer{func() error { return nil }}}, func(context.Context) (Connection, error) {
		redials++
		return nil, ctx.Err()
	}, &output{log: &answers{}})

	assert.NoError(t, err)
	assert.Zero(t, redials)
}

// A stop does not hide an output the broker refuses during the drain.
func TestServeReturnsARefusedOutputAfterTheContextHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	a := &answers{}
	refused := errors.New("access refused")
	cfg := handleX(func(fix.Message) (Result, error) {
		cancel()
		return Result{Outputs: []broker.Envelope{{Exchange: "trades"}}}, nil
	})

	err := New(cfg).Serve(ctx, newConnection("first", a, nil, tick(t, "XX01", 1, a)), noRedial, &output{log: a, err: refused})

	assert.ErrorIs(t, err, refused)
}

func TestServeStopsDuringTheRedial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	err := New(config()).Serve(ctx, newConnection("first", &answers{}, errors.New("connection lost")),
		func(ctx context.Context) (Connection, error) {
			cancel()
			return nil, ctx.Err()
		}, &output{log: &answers{}})

	assert.NoError(t, err)
}

func TestServeDoesNotRedialAfterARefusedOutput(t *testing.T) {
	a := &answers{}
	refused := errors.New("access refused")
	cfg := handleX(func(fix.Message) (Result, error) {
		return Result{Outputs: []broker.Envelope{{Exchange: "trades"}}}, nil
	})

	err := New(cfg).Serve(context.Background(), newConnection("first", a, nil, tick(t, "XX01", 1, a)), noRedial, &output{log: a, err: refused})

	assert.ErrorIs(t, err, refused)
	assert.Equal(t, []string{"close first"}, a.list)
}

// The broker is down for longer than the drain timeout. The output of the
// handled message waits for it.
func TestServeGivesTheOutputTimeWhileTheContextLives(t *testing.T) {
	a := &answers{}
	inHandler := make(chan struct{})
	cfg := handleX(func(fix.Message) (Result, error) {
		close(inHandler)
		return Result{Outputs: []broker.Envelope{{Body: []byte("x")}}}, nil
	})
	cfg.DrainTimeout = time.Millisecond
	src := sourceFunc(func(_ context.Context, deliver func(broker.Message)) error {
		deliver(tick(t, "XX01", 1, &answers{}))
		<-inHandler
		return errors.New("connection lost")
	})
	stop := errors.New("end of the test")

	p := New(cfg)
	err := p.Serve(context.Background(), struct {
		Source
		closer
	}{src, closer{func() error { return nil }}}, func(context.Context) (Connection, error) { return nil, stop },
		&output{log: a, syncDelay: 100 * time.Millisecond})

	assert.ErrorIs(t, err, stop)
	assert.Equal(t, uint64(1), p.Stats().Published)
}
