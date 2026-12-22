// Package instrument turns the FIX packets of an instrument into JSON
// messages. It remembers the definition of each instrument and what its last
// packets said, since a 35=X packet names no symbol and a trade does not say
// which side started it.
package instrument

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

// Reasons for a packet without an output.
const (
	// DropNoDefinition is a 35=X packet whose instrument has had no 35=d, or
	// whose definition could not be loaded. Its symbol is unknown.
	DropNoDefinition = "no_definition"
	// DropUnknownBoard is a packet of a board without a routing key.
	DropUnknownBoard = "unknown_board"
	// DropNoEntries is a 35=X packet with neither a book level nor a trade.
	DropNoEntries = "no_entries"
)

// Topics says where the messages go.
type Topics struct {
	Trades string // exchange of feed.Trade
	Quotes string // exchange of feed.Quote
	// BoardKeys maps a board (MarketSegmentID, tag 1300) to the routing key of
	// its messages.
	BoardKeys map[string]string
}

// loadRetry is how long a Tracker takes an instrument for unknown before it
// asks the Store again. Without it every packet of the instrument would wait
// for a lookup.
const loadRetry = 5 * time.Second

// Tracker holds the state of a set of instruments. It has no locks. All
// packets of an instrument have to reach the same Tracker, one at a time. The
// partitions of the processor do that, and every partition has its own.
type Tracker struct {
	topics Topics
	store  Store
	known  map[Key]*Record
	// missing holds when an instrument was last looked up without success.
	missing map[Key]time.Time
	now     func() time.Time

	warnLoad sync.Once
}

// NewTracker returns a Tracker that knows what is in store. With a nil store
// it starts empty and keeps its records in memory only.
func NewTracker(topics Topics, store Store) *Tracker {
	if store == nil {
		store = noStore{}
	}
	return &Tracker{
		topics:  topics,
		store:   store,
		known:   make(map[Key]*Record),
		missing: make(map[Key]time.Time),
		now:     time.Now,
	}
}

// Define handles a 35=d packet. It publishes nothing. The exchange sends one
// definition per instrument and board before the day starts. A definition
// with another SendingTime starts a new day and forgets the book, the prices
// and the totals. One with the same SendingTime is a copy and changes nothing.
func (t *Tracker) Define(msg fix.Message) (processor.Result, error) {
	f := fieldReader{msg: msg}
	key := f.key()
	definition := Definition{Symbol: f.text(fix.TagSymbol), SentAt: f.time(fix.TagSendingTime)}
	if f.err != nil {
		return processor.Result{}, f.err
	}
	if r := t.lookup(key); r != nil && r.Definition.SentAt.Equal(definition.SentAt) {
		return processor.Result{}, nil
	}
	r := &Record{Definition: definition}
	t.known[key] = r
	delete(t.missing, key)
	t.store.SaveDefinition(key, *r)
	return processor.Result{}, nil
}

// lookup returns the record of key from memory or else from the store, and
// nil when neither has it.
func (t *Tracker) lookup(key Key) *Record {
	if r, ok := t.known[key]; ok {
		return r
	}
	if at, ok := t.missing[key]; ok && t.now().Sub(at) < loadRetry {
		return nil
	}
	r, ok, err := t.store.Load(key)
	if err != nil {
		t.warnLoad.Do(func() {
			log.Printf("WARN op=record_load_failed security_id=%s board=%s err=%v", key.SecurityID, key.Board, err)
		})
	}
	if err != nil || !ok {
		t.missing[key] = t.now()
		return nil
	}
	delete(t.missing, key)
	t.known[key] = &r
	return &r
}

// Refresh handles a 35=X packet. A packet with book levels replaces the whole
// book and gives a feed.Quote. A packet with a trade gives a feed.Trade.
func (t *Tracker) Refresh(msg fix.Message) (processor.Result, error) {
	r, err := readRefresh(msg)
	if err != nil {
		return processor.Result{}, err
	}
	routingKey, ok := t.topics.BoardKeys[r.key.Board]
	if !ok {
		return processor.Result{Dropped: DropUnknownBoard}, nil
	}
	rec := t.lookup(r.key)
	if rec == nil {
		return processor.Result{Dropped: DropNoDefinition}, nil
	}

	var out []broker.Envelope
	add := func(exchange string, message any) error {
		body, err := json.Marshal(message)
		if err != nil {
			return err
		}
		out = append(out, broker.Envelope{Exchange: exchange, RoutingKey: routingKey, Body: body})
		return nil
	}
	// The trade comes first. Its side depends on the book before this packet.
	if r.fill != nil {
		if err := add(t.topics.Trades, rec.trade(r)); err != nil {
			return processor.Result{}, err
		}
	}
	if r.book != nil {
		rec.Day.Book = *r.book
		if err := add(t.topics.Quotes, rec.quote(r)); err != nil {
			return processor.Result{}, err
		}
	}
	if len(out) == 0 {
		return processor.Result{Dropped: DropNoEntries}, nil
	}
	t.store.SaveDay(r.key, *rec)
	return processor.Result{Outputs: out}, nil
}

// trade applies the trade of r to rec and returns its message.
func (rec *Record) trade(r refresh) feed.Trade {
	d := &rec.Day
	out := feed.Trade{
		Symbol:    rec.Definition.Symbol,
		Board:     r.key.Board,
		Session:   r.session,
		Seq:       r.seq,
		Time:      r.at,
		Price:     r.fill.price,
		Volume:    r.fill.size,
		Side:      aggressor(r.fill.price, d.Book),
		CumVolume: r.fill.cumVolume,
		CumValue:  r.fill.cumValue,
	}
	if d.Traded {
		// The total has to be copied before it is replaced below.
		prev := d.CumVolume
		out.PrevCumVolume = &prev
	} else {
		d.High, d.Low = r.fill.price, r.fill.price
	}
	d.Traded = true
	d.Last = r.fill.price
	d.CumVolume = r.fill.cumVolume
	if r.open > 0 {
		d.Open = r.open
	}
	d.High = max(d.High, r.fill.price, r.high)
	d.Low = min(d.Low, r.fill.price)
	if r.low > 0 {
		d.Low = min(d.Low, r.low)
	}
	out.Open, out.High, out.Low = d.Open, d.High, d.Low
	return out
}

// aggressor infers the side of a trade from the book it hit. The packets do
// not carry it. A price at the best ask or above means that a buyer started
// the trade, and a price at the best bid or below a seller.
func aggressor(price int64, b Book) string {
	ask, bid := b.Asks[0].Price, b.Bids[0].Price
	switch {
	case ask > 0 && price >= ask:
		return feed.SideBuy
	case bid > 0 && price <= bid:
		return feed.SideSell
	default:
		return feed.SideUnknown
	}
}

// quote returns the message of the current book.
func (rec *Record) quote(r refresh) feed.Quote {
	bids, asks := rec.Day.Book.Bids, rec.Day.Book.Asks
	return feed.Quote{
		Symbol:  rec.Definition.Symbol,
		Board:   r.key.Board,
		Session: r.session,
		Seq:     r.seq,
		Time:    r.at,

		Bid1Px: bids[0].Price, Bid1Qty: bids[0].Size,
		Bid2Px: bids[1].Price, Bid2Qty: bids[1].Size,
		Bid3Px: bids[2].Price, Bid3Qty: bids[2].Size,
		Ask1Px: asks[0].Price, Ask1Qty: asks[0].Size,
		Ask2Px: asks[1].Price, Ask2Qty: asks[1].Size,
		Ask3Px: asks[2].Price, Ask3Qty: asks[2].Size,

		BidTotal:  bids[0].Size + bids[1].Size + bids[2].Size,
		AskTotal:  asks[0].Size + asks[1].Size + asks[2].Size,
		LastPrice: rec.Day.Last,
	}
}
