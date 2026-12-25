package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// events is the order of everything that happened.
type events []string

type answer struct {
	id     string
	events *events
	err    error
}

func (a answer) add(kind string) error {
	*a.events = append(*a.events, kind+" "+a.id)
	return a.err
}

func (a answer) Ack() error     { return a.add("ack") }
func (a answer) Requeue() error { return a.add("requeue") }
func (a answer) Reject() error  { return a.add("reject") }

// source delivers its messages and then returns err, or ends ctx when err is
// nil.
type source struct {
	messages []broker.Message
	err      error
	cancel   context.CancelFunc
	events   *events
}

func (s *source) Run(_ context.Context, deliver func(broker.Message)) error {
	for _, m := range s.messages {
		deliver(m)
	}
	if s.err == nil {
		s.cancel()
	}
	return s.err
}

func (s *source) Close() error {
	*s.events = append(*s.events, "close")
	return nil
}

var tradeTime = time.Date(2026, 3, 2, 23, 59, 59, int(250*time.Millisecond), time.UTC)

func trade(t *testing.T, seq int64, at time.Time, e *events) broker.Message {
	t.Helper()
	body, err := json.Marshal(feed.Trade{Symbol: "AAA", Board: "MAIN", Seq: seq, Time: at, Price: 64000, Volume: 200})
	require.NoError(t, err)
	return broker.Message{Body: body, Settler: answer{id: strconv.FormatInt(seq, 10), events: e}}
}

// serve relays the messages and records each publish as "publish <seq>".
func serve(t *testing.T, e *events, fail func(call int) error, messages ...broker.Message) (Stats, [][]byte) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sent [][]byte
	calls := 0
	r := New(func(_ context.Context, body []byte) error {
		calls++
		if fail != nil {
			if err := fail(calls); err != nil {
				*e = append(*e, "failed")
				return err
			}
		}
		var got Trade
		require.NoError(t, json.Unmarshal(body, &got))
		*e = append(*e, "publish "+strconv.FormatInt(got.Seq, 10))
		sent = append(sent, body)
		return nil
	})
	r.wait = func(context.Context, time.Duration) error { return nil }
	stats, err := r.Serve(ctx, &source{messages: messages, cancel: cancel, events: e}, nil)
	require.NoError(t, err)
	return stats, sent
}

func TestRelayAddsTheUnixTimeOfTheTrade(t *testing.T) {
	e := &events{}

	stats, sent := serve(t, e, nil, trade(t, 2, tradeTime, e))

	assert.Equal(t, Stats{Relayed: 1}, stats)
	assert.Equal(t, events{"publish 2", "ack 2", "close"}, *e)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(sent[0], &fields))
	// date -ud 2026-03-02T23:59:59Z +%s gives 1772495999.
	assert.InDelta(t, 1772495999250, fields["unix_time"], 0)
	assert.Equal(t, "AAA", fields["symbol"])
	assert.Equal(t, "2026-03-02T23:59:59.25Z", fields["time"])
}

func TestRelaySkipsACopy(t *testing.T) {
	e := &events{}
	// Seq 2 comes back in a later session of the sender.
	stats, _ := serve(t, e, nil,
		trade(t, 2, tradeTime, e), trade(t, 3, tradeTime, e), trade(t, 2, tradeTime, e), trade(t, 2, tradeTime.Add(time.Hour), e))

	assert.Equal(t, Stats{Relayed: 3, Copies: 1}, stats)
	assert.Equal(t, events{"publish 2", "ack 2", "publish 3", "ack 3", "ack 2", "publish 2", "ack 2", "close"}, *e)
}

func TestRelayRejectsWhatIsNotATrade(t *testing.T) {
	var logged bytes.Buffer
	output := log.Writer()
	t.Cleanup(func() { log.SetOutput(output) })
	log.SetOutput(&logged)

	e := &events{}
	quote, err := json.Marshal(feed.Quote{
		Symbol: "AAA", Board: "MAIN", Seq: 2, Time: tradeTime, Bid1Px: 63900, Bid1Qty: 100,
	})
	require.NoError(t, err)

	stats, sent := serve(t, e, nil,
		broker.Message{Body: []byte("{}"), Settler: answer{id: "empty", events: e}},
		broker.Message{Body: quote, Settler: answer{id: "quote", events: e}},
		broker.Message{Body: []byte("8=FIX.4.4"), Settler: answer{id: "bad", events: e}},
		trade(t, 1, tradeTime, e),
	)
	assert.Equal(t, Stats{Relayed: 1, Rejected: 3}, stats)
	assert.Equal(t, events{"reject empty", "reject quote", "reject bad", "publish 1", "ack 1", "close"}, *e)
	assert.Equal(t, 1, len(sent))
	assert.Contains(t, logged.String(), "WARN op=message_rejected err=trade requires a symbol, board, time and positive volume")
	assert.Equal(t, 1, bytes.Count(logged.Bytes(), []byte("op=message_rejected")))
}

func TestRelayRejectsEachInvalidTradeField(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		value any
	}{
		{name: "missing symbol", field: "symbol"},
		{name: "missing board", field: "board"},
		{name: "missing time", field: "time"},
		{name: "zero volume", field: "volume", value: 0},
		{name: "negative volume", field: "volume", value: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := map[string]any{
				"symbol": "AAA",
				"board":  "MAIN",
				"time":   tradeTime,
				"seq":    1,
				"price":  64000,
				"volume": 200,
			}
			if tc.value == nil {
				delete(fields, tc.field)
			} else {
				fields[tc.field] = tc.value
			}
			body, err := json.Marshal(fields)
			require.NoError(t, err)
			e := &events{}

			stats, sent := serve(t, e, nil, broker.Message{Body: body, Settler: answer{id: "1", events: e}})

			assert.Equal(t, Stats{Rejected: 1}, stats)
			assert.Empty(t, sent)
			assert.Equal(t, events{"reject 1", "close"}, *e)
		})
	}
}

func TestRelayHoldsTheTradeUntilItGoesThrough(t *testing.T) {
	e := &events{}

	stats, _ := serve(t, e, func(call int) error {
		if call <= 2 {
			return errors.New("connection refused")
		}
		return nil
	}, trade(t, 1, tradeTime, e), trade(t, 2, tradeTime, e))

	assert.Equal(t, Stats{Relayed: 2}, stats)
	assert.Equal(t, events{"failed", "failed", "publish 1", "ack 1", "publish 2", "ack 2", "close"}, *e)
}

func TestRelayStopsDuringARetry(t *testing.T) {
	e := &events{}
	ctx, cancel := context.WithCancel(context.Background())
	r := New(func(context.Context, []byte) error { return errors.New("connection refused") })
	waits := []time.Duration{}
	r.wait = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 7 {
			cancel()
		}
		return ctx.Err()
	}

	stats, err := r.Serve(ctx, &source{messages: []broker.Message{trade(t, 1, tradeTime, e)}, cancel: cancel, events: e}, nil)

	require.NoError(t, err)
	assert.Equal(t, Stats{Unsettled: 1}, stats)
	assert.Equal(t, events{"close"}, *e, "no answer")
	assert.Equal(t, 5*time.Second, waits[6])
}

func TestRelayGoesOnWithTheNextSource(t *testing.T) {
	e := &events{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lost := trade(t, 1, tradeTime, e)
	lost.Settler = answer{id: "1 lost", events: e, err: errors.New("channel closed")}
	first := &source{messages: []broker.Message{lost}, err: errors.New("connection lost"), events: e}
	second := &source{messages: []broker.Message{trade(t, 1, tradeTime, e)}, cancel: cancel, events: e}
	published := 0
	r := New(func(context.Context, []byte) error { published++; return nil })

	stats, err := r.Serve(ctx, first, func(context.Context) (Source, error) { return second, nil })

	require.NoError(t, err)
	assert.Equal(t, 1, published, "the second delivery is a copy")
	assert.Equal(t, Stats{Copies: 1, Unsettled: 1}, stats)
	assert.Equal(t, events{"ack 1 lost", "close", "ack 1", "close"}, *e)
}

func TestRelayReturnsARefusedRedial(t *testing.T) {
	refused := errors.New("access refused")

	_, err := New(nil).Serve(context.Background(), &source{err: errors.New("connection lost"), events: &events{}},
		func(context.Context) (Source, error) { return nil, refused })

	assert.ErrorIs(t, err, refused)
}

func TestRecentForgetsTheOldest(t *testing.T) {
	var r recent
	for i := range int64(remembered + 2) {
		r.add(tradeID{seq: i})
	}

	assert.False(t, r.has(tradeID{seq: 0}))
	assert.False(t, r.has(tradeID{seq: 1}))
	assert.True(t, r.has(tradeID{seq: 2}))
	assert.True(t, r.has(tradeID{seq: remembered + 1}))
	assert.Len(t, r.known, remembered)
}
