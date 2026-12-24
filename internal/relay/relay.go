// Package relay is a downstream consumer of the trades. It adds the Unix time
// to every trade and passes it on.
package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

const (
	minBackoff = 200 * time.Millisecond
	maxBackoff = 5 * time.Second

	// remembered is the number of trades a Relay can recognise a copy of. It
	// is far more than the processor has under way at a time.
	remembered = 4096
)

// Trade is a trade as it is passed on.
type Trade struct {
	feed.Trade
	// UnixTime is Time in milliseconds since 1970. It comes from the exchange
	// and not from the clock of this process. A recorded trade that is played
	// again keeps its own time.
	UnixTime int64 `json:"unix_time"`
}

// Source delivers trades and owns its connection.
type Source interface {
	Run(ctx context.Context, deliver func(broker.Message)) error
	Close() error
}

// Publish passes one message on. An error means that it may not have arrived.
type Publish func(ctx context.Context, body []byte) error

// Stats counts the messages by what became of them.
type Stats struct {
	Relayed uint64
	// Copies were passed on before. They are acked.
	Copies uint64
	// Rejected messages are not a trade in JSON.
	Rejected uint64
	// Unsettled messages got no answer. The broker delivers them again.
	Unsettled uint64
}

// Relay passes trades on one at a time, in the order of the queue.
type Relay struct {
	publish Publish
	wait    func(ctx context.Context, d time.Duration) error
	recent  recent
	stats   Stats

	warnRejected, warnSettle sync.Once
}

// New returns a Relay that passes trades to publish.
func New(publish Publish) *Relay {
	return &Relay{publish: publish, wait: sleep}
}

// Serve relays the trades of src until ctx ends. When src fails it goes on
// with the next one from redial, and it returns the error when redial fails.
// It closes every source.
func (r *Relay) Serve(ctx context.Context, src Source, redial func(context.Context) (Source, error)) (Stats, error) {
	for {
		err := src.Run(ctx, func(m broker.Message) { r.handle(ctx, m) })
		if closeErr := src.Close(); closeErr != nil {
			log.Printf("WARN op=source_close_failed err=%v", closeErr)
		}
		if err == nil || ctx.Err() != nil {
			return r.stats, nil
		}
		log.Printf("WARN op=source_lost action=reconnect err=%v", err)
		if src, err = redial(ctx); err != nil {
			if ctx.Err() != nil {
				return r.stats, nil
			}
			return r.stats, fmt.Errorf("source: %w", err)
		}
	}
}

// handle passes one trade on and then acknowledges it. A trade that cannot be
// passed on before ctx ends is left without an answer.
func (r *Relay) handle(ctx context.Context, m broker.Message) {
	var t Trade
	err := json.Unmarshal(m.Body, &t.Trade)
	if err == nil && (t.Symbol == "" || t.Board == "" || t.Time.IsZero() || t.Volume <= 0) {
		err = errors.New("trade requires a symbol, board, time and positive volume")
	}
	if err != nil {
		r.warnRejected.Do(func() { log.Printf("WARN op=message_rejected err=%v", err) })
		r.settle(m.Reject, &r.stats.Rejected)
		return
	}
	id := tradeID{t.Symbol, t.Board, t.Seq, t.Time.UnixNano()}
	if r.recent.has(id) {
		r.settle(m.Ack, &r.stats.Copies)
		return
	}
	t.UnixTime = t.Time.UnixMilli()
	body, err := json.Marshal(t)
	if err == nil {
		err = r.send(ctx, body)
	}
	if err != nil {
		r.stats.Unsettled++
		return
	}
	r.recent.add(id)
	r.settle(m.Ack, &r.stats.Relayed)
}

// send publishes body, again and again until it goes through or ctx ends. The
// trades behind it wait in the queue meanwhile.
func (r *Relay) send(ctx context.Context, body []byte) error {
	backoff := minBackoff
	for attempts := 1; ; attempts++ {
		err := r.publish(ctx, body)
		if err == nil {
			if attempts > 1 {
				log.Printf("op=publish_recovered attempts=%d", attempts)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempts == 1 {
			log.Printf("WARN op=publish_failed action=retry err=%v", err)
		}
		if err := r.wait(ctx, backoff); err != nil {
			return err
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (r *Relay) settle(answer func() error, counter *uint64) {
	if err := answer(); err != nil {
		r.stats.Unsettled++
		r.warnSettle.Do(func() { log.Printf("WARN op=settle_failed err=%v", err) })
		return
	}
	*counter++
}

// tradeID tells a trade from every other one. The sequence number alone does
// not. It starts at 1 again when the sender restarts.
type tradeID struct {
	symbol, board string
	seq, time     int64
}

// recent remembers the last trades. The zero value is empty.
type recent struct {
	known map[tradeID]struct{}
	// ring holds the same trades in the order they came, the oldest at next
	// once it is full.
	ring []tradeID
	next int
}

func (r *recent) has(id tradeID) bool {
	_, ok := r.known[id]
	return ok
}

func (r *recent) add(id tradeID) {
	if r.known == nil {
		r.known = make(map[tradeID]struct{}, remembered)
	}
	if len(r.ring) < remembered {
		r.ring = append(r.ring, id)
	} else {
		delete(r.known, r.ring[r.next])
		r.ring[r.next] = id
		r.next = (r.next + 1) % remembered
	}
	r.known[id] = struct{}{}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
