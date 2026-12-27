package instrument

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/internal/sim"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

var topics = Topics{
	Trades:    "trades",
	Quotes:    "quotes",
	BoardKeys: map[string]string{"MAIN": "main", "ODD": "odd"},
}

var (
	at   = time.Date(2026, 3, 2, 2, 15, 30, 250_000_000, time.UTC)
	aaa  = sim.Instrument{Symbol: "AAA", SecurityID: "XX000000AAA1", RefPrice: 25000, High: 26750, Low: 23250}
	bids = []sim.Level{{Price: 24950, Size: 100}, {Price: 24900, Size: 200}, {Price: 24850, Size: 300}}
	asks = []sim.Level{{Price: 25000, Size: 400}, {Price: 25050, Size: 500}, {Price: 25100, Size: 600}}
)

func header(seq int) sim.Header { return sim.Header{Seq: seq, SendingTime: at} }

func decode(t *testing.T, raw []byte, err error) fix.Message {
	t.Helper()
	require.NoError(t, err)
	msg, err := fix.Decode(raw)
	require.NoError(t, err)
	return msg
}

func definition(t *testing.T) fix.Message { return definitionAt(t, at) }

func definitionAt(t *testing.T, sent time.Time) fix.Message {
	raw, err := sim.SecurityDefinition(sim.Header{Seq: 1, SendingTime: sent}, aaa)
	return decode(t, raw, err)
}

// memory is a Store that keeps the records in a map.
type memory struct {
	records map[Key]Record
	loads   int
	// saves lists the calls of the two Save methods.
	saves []string
}

func newMemory() *memory { return &memory{records: make(map[Key]Record)} }

func (m *memory) Load(key Key) (Record, bool) {
	m.loads++
	r, ok := m.records[key]
	return r, ok
}

func (m *memory) SaveDefinition(key Key, r Record) {
	m.saves = append(m.saves, "definition")
	m.records[key] = r
}

func (m *memory) SaveDay(key Key, r Record) {
	m.saves = append(m.saves, "day")
	m.records[key] = r
}

func orderBook(t *testing.T, seq int, bids, asks []sim.Level) fix.Message {
	raw, err := sim.OrderBook(header(seq), aaa.SecurityID, at, bids, asks)
	return decode(t, raw, err)
}

func trade(t *testing.T, seq int, f sim.Fill) fix.Message {
	raw, err := sim.Trade(header(seq), aaa.SecurityID, at, f)
	return decode(t, raw, err)
}

// packet builds a 35=X packet by hand. head replaces the fields of a valid
// packet by tag, and an empty value removes the field. entries follow as they
// are.
func packet(t *testing.T, head map[int]string, count string, entries ...fix.Field) fix.Message {
	t.Helper()
	var fields []fix.Field
	for _, f := range []fix.Field{
		{Tag: fix.TagMsgSeqNum, Value: "9"},
		{Tag: fix.TagSendingTime, Value: "20260302-02:15:30"},
		{Tag: fix.TagSecurityID, Value: aaa.SecurityID},
		{Tag: fix.TagMarketSegmentID, Value: "MAIN"},
		{Tag: fix.TagTradingSessionID, Value: "CONT"},
		{Tag: fix.TagTransactTime, Value: "20260302-02:15:30"},
		{Tag: fix.TagTotalVolumeTraded, Value: "100"},
		{Tag: fix.TagGrossTradeAmt, Value: "2500000"},
	} {
		if v, ok := head[f.Tag]; ok {
			f.Value = v
		}
		if f.Value != "" {
			fields = append(fields, f)
		}
	}
	fields = append(fields, fix.Field{Tag: fix.TagNoMDEntries, Value: count})
	raw, err := fix.Encode("X", append(fields, entries...))
	return decode(t, raw, err)
}

func entry(kind string, more ...fix.Field) []fix.Field {
	return append([]fix.Field{{Tag: fix.TagMDUpdateAction, Value: "0"}, {Tag: fix.TagMDEntryType, Value: kind}}, more...)
}

func priced(kind, price, size string) []fix.Field {
	return entry(kind, fix.Field{Tag: fix.TagMDEntryPx, Value: price}, fix.Field{Tag: fix.TagMDEntrySize, Value: size})
}

func leveled(kind, position, price, size string) []fix.Field {
	return entry(kind,
		fix.Field{Tag: fix.TagMDEntryPositionNo, Value: position},
		fix.Field{Tag: fix.TagMDEntryPx, Value: price},
		fix.Field{Tag: fix.TagMDEntrySize, Value: size})
}

// defined returns a Tracker that knows aaa.
func defined(t *testing.T) *Tracker { return definedIn(t, newMemory()) }

func definedIn(t *testing.T, store Store) *Tracker {
	t.Helper()
	tr := NewTracker(topics, store)
	res, err := tr.Define(definition(t))
	require.NoError(t, err)
	require.Equal(t, processor.Result{}, res, "a definition has no output")
	return tr
}

// one checks that res has a single output on exchange and decodes it.
func one[T any](t *testing.T, res processor.Result, err error, exchange string) T {
	t.Helper()
	require.NoError(t, err)
	require.Len(t, res.Outputs, 1)
	assert.Empty(t, res.Dropped)
	assert.Equal(t, exchange, res.Outputs[0].Exchange)
	assert.Equal(t, "main", res.Outputs[0].RoutingKey)
	var out T
	require.NoError(t, json.Unmarshal(res.Outputs[0].Body, &out))
	return out
}

func refreshTrade(t *testing.T, tr *Tracker, f sim.Fill) feed.Trade {
	t.Helper()
	res, err := tr.Refresh(trade(t, 5, f))
	return one[feed.Trade](t, res, err, "trades")
}

func TestRefreshPublishesTheBook(t *testing.T) {
	tr := defined(t)

	res, err := tr.Refresh(orderBook(t, 2, bids, asks))

	require.NoError(t, err)
	require.Len(t, res.Outputs, 1)
	assert.JSONEq(t, `{
		"symbol": "AAA", "board": "MAIN", "session": "CONT", "seq": 2, "time": "2026-03-02T02:15:30.25Z",
		"bid1_px": 24950, "bid1_qty": 100, "bid2_px": 24900, "bid2_qty": 200, "bid3_px": 24850, "bid3_qty": 300,
		"ask1_px": 25000, "ask1_qty": 400, "ask2_px": 25050, "ask2_qty": 500, "ask3_px": 25100, "ask3_qty": 600,
		"bid_total": 600, "ask_total": 1500
	}`, string(res.Outputs[0].Body))
}

func TestRefreshPublishesTheTrade(t *testing.T) {
	tr := defined(t)
	_, err := tr.Refresh(orderBook(t, 2, bids, asks))
	require.NoError(t, err)

	res, err := tr.Refresh(trade(t, 3, sim.Fill{
		Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000,
		Extras: []sim.PriceEntry{{Type: "4", Price: 25000}, {Type: "7", Price: 25000}, {Type: "8", Price: 25000}},
	}))

	require.NoError(t, err)
	require.Len(t, res.Outputs, 1)
	assert.JSONEq(t, `{
		"symbol": "AAA", "board": "MAIN", "session": "CONT", "seq": 3, "time": "2026-03-02T02:15:30.25Z",
		"price": 25000, "volume": 100, "side": "B",
		"cum_volume": 100, "cum_value": 2500000, "prev_cum_volume": null,
		"open": 25000, "high": 25000, "low": 25000
	}`, string(res.Outputs[0].Body))
}

func TestTradeSide(t *testing.T) {
	tests := []struct {
		name  string
		price int64
		bids  []sim.Level
		asks  []sim.Level
		want  string
	}{
		{"at the best ask", 25000, bids, asks, feed.SideBuy},
		{"through the best ask", 25050, bids, asks, feed.SideBuy},
		{"at the best bid", 24950, bids, asks, feed.SideSell},
		{"through the best bid", 24900, bids, asks, feed.SideSell},
		{"inside the spread", 24970, bids, asks, feed.SideUnknown},
		{"below the only side, the ask", 24000, nil, asks, feed.SideUnknown},
		{"at the only side, the bid", 24950, bids, nil, feed.SideSell},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := defined(t)
			_, err := tr.Refresh(orderBook(t, 2, tt.bids, tt.asks))
			require.NoError(t, err)

			got := refreshTrade(t, tr, sim.Fill{Price: tt.price, Size: 100, TotalVolume: 100, TotalValue: 100 * tt.price})

			assert.Equal(t, tt.want, got.Side)
		})
	}
}

func TestTradeBeforeTheFirstBookHasNoSide(t *testing.T) {
	got := refreshTrade(t, defined(t), sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})

	assert.Equal(t, feed.SideUnknown, got.Side)
	assert.Zero(t, got.Open, "the packet has no opening price")
}

// A trade is compared with the book the traders saw, which is the one before
// its packet.
func TestTradeWithANewBookUsesTheBookBefore(t *testing.T) {
	tr := defined(t)
	_, err := tr.Refresh(orderBook(t, 2, bids, asks))
	require.NoError(t, err)

	fields := priced("2", "25000", "100")
	fields = append(fields, leveled("0", "1", "25000", "10")...)
	res, err := tr.Refresh(packet(t, nil, "2", fields...))

	require.NoError(t, err)
	require.Len(t, res.Outputs, 2)
	var tradeOut feed.Trade
	require.NoError(t, json.Unmarshal(res.Outputs[0].Body, &tradeOut))
	assert.Equal(t, "trades", res.Outputs[0].Exchange)
	assert.Equal(t, feed.SideBuy, tradeOut.Side)
	var quote feed.Quote
	require.NoError(t, json.Unmarshal(res.Outputs[1].Body, &quote))
	assert.Equal(t, "quotes", res.Outputs[1].Exchange)
	assert.Equal(t, int64(25000), quote.LastPrice)
	assert.Zero(t, quote.Ask1Px, "the packet replaces the whole book")
}

func TestTradesAccumulate(t *testing.T) {
	tr := defined(t)

	first := refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000,
		Extras: []sim.PriceEntry{{Type: "4", Price: 25000}}})
	second := refreshTrade(t, tr, sim.Fill{Price: 25100, Size: 200, TotalVolume: 300, TotalValue: 7_520_000,
		Extras: []sim.PriceEntry{{Type: "7", Price: 25100}}})
	third := refreshTrade(t, tr, sim.Fill{Price: 24900, Size: 100, TotalVolume: 900, TotalValue: 22_000_000,
		Extras: []sim.PriceEntry{{Type: "7", Price: 25200}, {Type: "8", Price: 24800}}})
	last, err := tr.Refresh(orderBook(t, 9, bids, asks))

	assert.Nil(t, first.PrevCumVolume)
	require.NotNil(t, second.PrevCumVolume)
	assert.Equal(t, int64(100), *second.PrevCumVolume)
	assert.Equal(t, int64(300), second.CumVolume)
	assert.Equal(t, [3]int64{25000, 25100, 25000}, [3]int64{second.Open, second.High, second.Low})
	require.NotNil(t, third.PrevCumVolume)
	// 600 more in the total than before, 100 in this trade: trades are missing.
	assert.Equal(t, int64(300), *third.PrevCumVolume)
	assert.Equal(t, int64(900), third.CumVolume)
	assert.Equal(t, [3]int64{25000, 25200, 24800}, [3]int64{third.Open, third.High, third.Low})
	assert.Equal(t, int64(24900), one[feed.Quote](t, last, err, "quotes").LastPrice)
}

// The total before a trade is the one the exchange announced. Adding up the
// trades would hide the ones that got lost.
func TestPrevCumVolumeCountsLostTrades(t *testing.T) {
	tr := defined(t)
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 900, TotalValue: 22_500_000})

	got := refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 1000, TotalValue: 25_000_000})

	require.NotNil(t, got.PrevCumVolume)
	assert.Equal(t, int64(900), *got.PrevCumVolume)
}

// The packets announce no high and no low.
func TestTradesMoveTheHighAndTheLow(t *testing.T) {
	tr := defined(t)
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})
	refreshTrade(t, tr, sim.Fill{Price: 25100, Size: 100, TotalVolume: 200, TotalValue: 5_010_000})

	got := refreshTrade(t, tr, sim.Fill{Price: 24900, Size: 100, TotalVolume: 300, TotalValue: 7_500_000})

	assert.Equal(t, int64(25100), got.High)
	assert.Equal(t, int64(24900), got.Low)
}

func TestDefinitionStartsANewDay(t *testing.T) {
	tr := defined(t)
	_, err := tr.Refresh(orderBook(t, 2, bids, asks))
	require.NoError(t, err)
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})

	_, err = tr.Define(definitionAt(t, at.Add(24*time.Hour)))
	require.NoError(t, err)
	got := refreshTrade(t, tr, sim.Fill{Price: 24000, Size: 100, TotalVolume: 100, TotalValue: 2_400_000})

	assert.Nil(t, got.PrevCumVolume)
	assert.Equal(t, feed.SideUnknown, got.Side)
	assert.Equal(t, int64(24000), got.High)
}

func TestAnOlderDefinitionKeepsTheDay(t *testing.T) {
	tr := defined(t)
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})

	_, err := tr.Define(definitionAt(t, at.Add(-24*time.Hour)))
	require.NoError(t, err)
	got := refreshTrade(t, tr, sim.Fill{Price: 25100, Size: 100, TotalVolume: 200, TotalValue: 5_010_000})

	require.NotNil(t, got.PrevCumVolume)
	assert.Equal(t, int64(100), *got.PrevCumVolume)
}

// Six entries are not what makes a packet an order book.
func TestRefreshReadsABookWithAnyNumberOfLevels(t *testing.T) {
	tr := defined(t)

	res, err := tr.Refresh(orderBook(t, 2, bids[:1], asks[:2]))

	got := one[feed.Quote](t, res, err, "quotes")
	assert.Equal(t, int64(24950), got.Bid1Px)
	assert.Zero(t, got.Bid2Px)
	assert.Equal(t, int64(25050), got.Ask2Px)
	assert.Equal(t, int64(100), got.BidTotal)
	assert.Equal(t, int64(900), got.AskTotal)
}

// The position tag decides the level. The order of the entries does not.
func TestRefreshPlacesLevelsByPosition(t *testing.T) {
	fields := leveled("0", "2", "24900", "200")
	fields = append(fields, leveled("0", "4", "24800", "400")...)
	fields = append(fields, leveled("0", "1", "24950", "100")...)

	res, err := defined(t).Refresh(packet(t, nil, "3", fields...))

	got := one[feed.Quote](t, res, err, "quotes")
	assert.Equal(t, int64(24950), got.Bid1Px)
	assert.Equal(t, int64(24900), got.Bid2Px)
	assert.Zero(t, got.Bid3Px)
	assert.Equal(t, int64(300), got.BidTotal, "level 4 is not part of the message")
}

// A trade of 23:59:59.9 that is sent after midnight belongs to the day before,
// whatever the clock of this machine says.
func TestATimeWithoutADateGetsTheDateOfTheSendingTime(t *testing.T) {
	msg := packet(t, map[int]string{
		fix.TagSendingTime:  "20260303-00:00:00.050",
		fix.TagTransactTime: "23:59:59.900",
	}, "1", priced("2", "25000", "100")...)

	res, err := defined(t).Refresh(msg)

	got := one[feed.Trade](t, res, err, "trades")
	assert.Equal(t, time.Date(2026, 3, 2, 23, 59, 59, 900_000_000, time.UTC), got.Time)
}

func TestRefreshSaysWhyThereIsNoOutput(t *testing.T) {
	book := leveled("0", "1", "24950", "100")
	tests := []struct {
		name string
		msg  fix.Message
		want string
	}{
		{"another instrument", packet(t, map[int]string{fix.TagSecurityID: "XX9"}, "1", book...), DropNoDefinition},
		{"another board of the instrument", packet(t, map[int]string{fix.TagMarketSegmentID: "ODD"}, "1", book...), DropNoDefinition},
		{"a board without a routing key", packet(t, map[int]string{fix.TagMarketSegmentID: "ZZZ"}, "1", book...), DropUnknownBoard},
		{"only an entry of another type", packet(t, nil, "1", priced("B", "1", "1")...), DropNoEntries},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := defined(t).Refresh(tt.msg)

			require.NoError(t, err)
			assert.Equal(t, processor.Result{Dropped: tt.want}, res)
		})
	}
}

func TestRefreshRejectsBrokenPackets(t *testing.T) {
	fill := priced("2", "25000", "100")
	changed := priced("2", "25000", "100")
	changed[0].Value = "1"
	twice := append(leveled("1", "1", "25000", "1"), leveled("1", "1", "25050", "1")...)
	tests := []struct {
		name    string
		head    map[int]string
		count   string
		entries []fix.Field
		want    string
	}{
		{"no instrument", map[int]string{fix.TagSecurityID: ""}, "1", fill, "tag 48 is missing"},
		{"a bad time", map[int]string{fix.TagTransactTime: "2:15"}, "1", fill, "tag 60: "},
		{"a trade without totals", map[int]string{fix.TagTotalVolumeTraded: ""}, "1", fill, "tag 387 is missing"},
		{"a price that is no number", nil, "1", priced("2", "25,000", "100"), "entry 1: tag 270 is \"25,000\""},
		{"a negative size", nil, "1", priced("2", "25000", "-1"), "entry 1: tag 271 is \"-1\""},
		{"a level without a position", nil, "1", priced("0", "25000", "100"), "entry 1: tag 290 is missing"},
		{"position 0", nil, "1", leveled("0", "0", "25000", "100"), "entry 1: tag 290 is \"0\""},
		{"a level twice", nil, "2", twice, "entry 2: level 1 of side 1 appears twice"},
		{"two trades", nil, "2", append(append([]fix.Field{}, fill...), fill...), "entry 2: a second trade"},
		{"an update instead of a new entry", nil, "1", changed, "entry 1: tag 279 is \"1\""},
		{"a wrong entry count", nil, "2", fill, "268"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := defined(t)

			res, err := tr.Refresh(packet(t, tt.head, tt.count, tt.entries...))

			assert.ErrorContains(t, err, tt.want)
			assert.Empty(t, res)
		})
	}
}

func TestDefineRejectsADefinitionWithoutASymbol(t *testing.T) {
	raw, err := fix.Encode("d", []fix.Field{{Tag: fix.TagSecurityID, Value: "XX1"}, {Tag: fix.TagMarketSegmentID, Value: "MAIN"}})
	_, err = NewTracker(topics, newMemory()).Define(decode(t, raw, err))

	assert.ErrorContains(t, err, "tag 55 is missing")
}

// UDP can deliver a packet twice, and a broker can redeliver it.
func TestARepeatedDefinitionKeepsTheDay(t *testing.T) {
	store := newMemory()
	tr := definedIn(t, store)
	refreshTrade(t, tr, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})

	_, err := tr.Define(definition(t))
	require.NoError(t, err)
	// The next processor gets the copy before it knows the instrument.
	next := NewTracker(topics, store)
	_, err = next.Define(definition(t))
	require.NoError(t, err)

	for name, tracker := range map[string]*Tracker{"same tracker": tr, "next processor": next} {
		got := refreshTrade(t, tracker, sim.Fill{Price: 25000, Size: 100, TotalVolume: 200, TotalValue: 5_000_000})
		require.NotNil(t, got.PrevCumVolume, name)
		assert.Equal(t, int64(100), *got.PrevCumVolume, name)
	}
}

func TestANewTrackerContinuesFromTheStore(t *testing.T) {
	store := newMemory()
	before := definedIn(t, store)
	_, err := before.Refresh(orderBook(t, 2, bids, asks))
	require.NoError(t, err)
	refreshTrade(t, before, sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000,
		Extras: []sim.PriceEntry{{Type: "4", Price: 25000}}})
	assert.Equal(t, []string{"definition", "day", "day"}, store.saves)

	after := NewTracker(topics, store)
	got := refreshTrade(t, after, sim.Fill{Price: 24950, Size: 100, TotalVolume: 200, TotalValue: 4_995_000})
	refreshTrade(t, after, sim.Fill{Price: 24950, Size: 100, TotalVolume: 300, TotalValue: 7_490_000})

	assert.Equal(t, "AAA", got.Symbol)
	assert.Equal(t, feed.SideSell, got.Side, "the book is known")
	require.NotNil(t, got.PrevCumVolume)
	assert.Equal(t, int64(100), *got.PrevCumVolume)
	assert.Equal(t, [3]int64{25000, 25000, 24950}, [3]int64{got.Open, got.High, got.Low})
	assert.Equal(t, 2, store.loads, "one per tracker, the rest comes from memory")
}

// The processor stops right after a book.
func TestANewTrackerKnowsTheLastBook(t *testing.T) {
	store := newMemory()
	_, err := definedIn(t, store).Refresh(orderBook(t, 2, bids, asks))
	require.NoError(t, err)

	got := refreshTrade(t, NewTracker(topics, store), sim.Fill{Price: 24950, Size: 100, TotalVolume: 100, TotalValue: 2_495_000})

	assert.Equal(t, feed.SideSell, got.Side)
}

func TestLookupsOfAnUnknownInstrumentAreSpacedOut(t *testing.T) {
	store := newMemory()
	tr := NewTracker(topics, store)
	now := at
	tr.now = func() time.Time { return now }
	refresh := func() string {
		res, err := tr.Refresh(orderBook(t, 2, bids, asks))
		require.NoError(t, err)
		return res.Dropped
	}

	for range 100 {
		assert.Equal(t, DropNoDefinition, refresh())
	}
	assert.Equal(t, 1, store.loads)

	now = now.Add(loadRetry)
	assert.Equal(t, DropNoDefinition, refresh())
	assert.Equal(t, 2, store.loads)

	// A definition ends the wait at once.
	_, err := tr.Define(definition(t))
	require.NoError(t, err)
	assert.Empty(t, refresh())
	assert.Equal(t, 2, store.loads)
}
