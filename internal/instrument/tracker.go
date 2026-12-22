// Package instrument turns the FIX packets of an instrument into JSON
// messages. It remembers the definition of each instrument and what its last
// packets said, since a 35=X packet names no symbol and a trade does not say
// which side started it.
package instrument

import (
	"encoding/json"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

// Reasons for a packet without an output.
const (
	// DropNoDefinition is a 35=X packet whose instrument has had no 35=d. Its
	// symbol is unknown.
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

// id names an instrument on one board. The same security has a separate book
// and separate totals on every board it trades on.
type id struct {
	security, board string
}

// state is what the tracker knows about one instrument. The zero values mean
// that nothing has been seen since the definition.
type state struct {
	symbol string
	book   book

	traded          bool // the fields below are valid
	last            int64
	cumVolume       int64
	open, high, low int64
}

// Tracker holds the state of a set of instruments. It has no locks. All
// packets of an instrument have to reach the same Tracker, one at a time. The
// partitions of the processor do that, and every partition has its own.
type Tracker struct {
	topics Topics
	known  map[id]*state
}

// NewTracker returns a Tracker that knows no instrument.
func NewTracker(topics Topics) *Tracker {
	return &Tracker{topics: topics, known: make(map[id]*state)}
}

// Define handles a 35=d packet. It publishes nothing. The exchange sends one
// definition per instrument and board before the day starts. A definition
// that arrives again starts a new day and forgets the book, the prices and
// the totals.
func (t *Tracker) Define(msg fix.Message) (processor.Result, error) {
	f := fieldReader{msg: msg}
	key := id{security: f.text(fix.TagSecurityID), board: f.text(fix.TagMarketSegmentID)}
	symbol := f.text(fix.TagSymbol)
	if f.err != nil {
		return processor.Result{}, f.err
	}
	t.known[key] = &state{symbol: symbol}
	return processor.Result{}, nil
}

// Refresh handles a 35=X packet. A packet with book levels replaces the whole
// book and gives a feed.Quote. A packet with a trade gives a feed.Trade.
func (t *Tracker) Refresh(msg fix.Message) (processor.Result, error) {
	r, err := readRefresh(msg)
	if err != nil {
		return processor.Result{}, err
	}
	routingKey, ok := t.topics.BoardKeys[r.id.board]
	if !ok {
		return processor.Result{Dropped: DropUnknownBoard}, nil
	}
	s, ok := t.known[r.id]
	if !ok {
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
		if err := add(t.topics.Trades, s.trade(r)); err != nil {
			return processor.Result{}, err
		}
	}
	if r.book != nil {
		s.book = *r.book
		if err := add(t.topics.Quotes, s.quote(r)); err != nil {
			return processor.Result{}, err
		}
	}
	if len(out) == 0 {
		return processor.Result{Dropped: DropNoEntries}, nil
	}
	return processor.Result{Outputs: out}, nil
}

// trade applies the trade of r to s and returns its message.
func (s *state) trade(r refresh) feed.Trade {
	out := feed.Trade{
		Symbol:    s.symbol,
		Board:     r.id.board,
		Session:   r.session,
		Seq:       r.seq,
		Time:      r.at,
		Price:     r.fill.price,
		Volume:    r.fill.size,
		Side:      aggressor(r.fill.price, s.book),
		CumVolume: r.fill.cumVolume,
		CumValue:  r.fill.cumValue,
	}
	if s.traded {
		// The total has to be copied before it is replaced below.
		prev := s.cumVolume
		out.PrevCumVolume = &prev
	} else {
		s.high, s.low = r.fill.price, r.fill.price
	}
	s.traded = true
	s.last = r.fill.price
	s.cumVolume = r.fill.cumVolume
	if r.open > 0 {
		s.open = r.open
	}
	s.high = max(s.high, r.fill.price, r.high)
	s.low = min(s.low, r.fill.price)
	if r.low > 0 {
		s.low = min(s.low, r.low)
	}
	out.Open, out.High, out.Low = s.open, s.high, s.low
	return out
}

// aggressor infers the side of a trade from the book it hit. The packets do
// not carry it. A price at the best ask or above means that a buyer started
// the trade, and a price at the best bid or below a seller.
func aggressor(price int64, b book) string {
	ask, bid := b.asks[0].price, b.bids[0].price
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
func (s *state) quote(r refresh) feed.Quote {
	bids, asks := s.book.bids, s.book.asks
	return feed.Quote{
		Symbol:  s.symbol,
		Board:   r.id.board,
		Session: r.session,
		Seq:     r.seq,
		Time:    r.at,

		Bid1Px: bids[0].price, Bid1Qty: bids[0].size,
		Bid2Px: bids[1].price, Bid2Qty: bids[1].size,
		Bid3Px: bids[2].price, Bid3Qty: bids[2].size,
		Ask1Px: asks[0].price, Ask1Qty: asks[0].size,
		Ask2Px: asks[1].price, Ask2Qty: asks[1].size,
		Ask3Px: asks[2].price, Ask3Qty: asks[2].size,

		BidTotal:  bids[0].size + bids[1].size + bids[2].size,
		AskTotal:  asks[0].size + asks[1].size + asks[2].size,
		LastPrice: s.last,
	}
}
