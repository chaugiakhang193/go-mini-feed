package feedtraps

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
	"github.com/chaugiakhang193/go-mini-feed/internal/instrument"
	"github.com/chaugiakhang193/go-mini-feed/internal/processor"
	"github.com/chaugiakhang193/go-mini-feed/internal/sim"
	"github.com/chaugiakhang193/go-mini-feed/pkg/feed"
)

var (
	stock  = sim.Instrument{Symbol: "AAA", SecurityID: "XX000000AAA9", RefPrice: 25000, High: 26750, Low: 23250}
	opened = time.Date(2026, 3, 2, 2, 15, 0, 0, time.UTC)
)

func decode(t *testing.T, raw []byte, err error) fix.Message {
	t.Helper()
	require.NoError(t, err)
	msg, err := fix.Decode(raw)
	require.NoError(t, err)
	return msg
}

// tracker returns the tracker of the processor with stock defined.
func tracker(t *testing.T) *instrument.Tracker {
	t.Helper()
	tr := instrument.NewTracker(instrument.Topics{
		Trades: "trades", Quotes: "quotes", BoardKeys: map[string]string{"MAIN": "main"},
	}, nil)
	raw, err := sim.SecurityDefinition(sim.Header{Seq: 1, SendingTime: opened}, stock)
	_, err = tr.Define(decode(t, raw, err))
	require.NoError(t, err)
	return tr
}

func output[T any](t *testing.T, res processor.Result, err error) T {
	t.Helper()
	require.NoError(t, err)
	require.Len(t, res.Outputs, 1)
	var out T
	require.NoError(t, json.Unmarshal(res.Outputs[0].Body, &out))
	return out
}

// Near the price limits a side of the book runs out of levels.
func TestABookIsNotKnownByItsNumberOfEntries(t *testing.T) {
	raw, err := sim.OrderBook(sim.Header{Seq: 2, SendingTime: opened}, stock.SecurityID, opened,
		[]sim.Level{{Price: 26750, Size: 900}, {Price: 26700, Size: 100}, {Price: 26650, Size: 100}},
		nil)
	msg := decode(t, raw, err)

	assert.Equal(t, "trade", CountClassify(msg), "three entries are not six")

	res, err := tracker(t).Refresh(msg)
	quote := output[feed.Quote](t, res, err)
	assert.Equal(t, int64(26750), quote.Bid1Px)
	assert.Equal(t, int64(1100), quote.BidTotal)
}

// A recorded packet of 2 March is replayed on 5 March, and a packet from just
// before midnight is read just after it.
func TestTheClockOfTheReceiverIsNotTheDateOfATrade(t *testing.T) {
	tests := []struct {
		name        string
		traded      time.Time
		sent        time.Time
		handled     time.Time
		wrongByDays int
	}{
		{"replay three days later", opened, opened, opened.AddDate(0, 0, 3), 3},
		{"across midnight",
			time.Date(2026, 3, 2, 23, 59, 59, 900_000_000, time.UTC),
			time.Date(2026, 3, 3, 0, 0, 0, 50_000_000, time.UTC),
			time.Date(2026, 3, 3, 0, 0, 0, 60_000_000, time.UTC), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := sim.Trade(sim.Header{Seq: 2, SendingTime: tt.sent, TimeOnly: true}, stock.SecurityID, tt.traded,
				sim.Fill{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000})
			msg := decode(t, raw, err)

			value, _ := msg.Get(fix.TagTransactTime)
			wrong, err := ClockDate(value, tt.handled)
			require.NoError(t, err)
			assert.Equal(t, tt.traded.AddDate(0, 0, tt.wrongByDays), wrong)

			res, err := tracker(t).Refresh(msg)
			assert.Equal(t, tt.traded, output[feed.Trade](t, res, err).Time)
		})
	}
}

// The second of three trades is lost. The packet says so twice: its own total
// is right, and the total before it does not add up.
func TestALostTradeShowsInTheTotals(t *testing.T) {
	tr := tracker(t)
	memory := &TotalFromMemory{}
	var last feed.Trade
	var remembered int64
	for _, f := range []sim.Fill{
		{Price: 25000, Size: 100, TotalVolume: 100, TotalValue: 2_500_000},
		// Lost: {Price: 25000, Size: 500, TotalVolume: 600, TotalValue: 15_000_000}
		{Price: 25000, Size: 200, TotalVolume: 800, TotalValue: 20_000_000},
	} {
		raw, err := sim.Trade(sim.Header{Seq: 2, SendingTime: opened}, stock.SecurityID, opened, f)
		res, err := tr.Refresh(decode(t, raw, err))
		last = output[feed.Trade](t, res, err)
		remembered = memory.Add(f.Size)
	}

	assert.Equal(t, int64(300), remembered, "the sum misses the lost trade")
	assert.Equal(t, int64(800), last.CumVolume)
	require.NotNil(t, last.PrevCumVolume)
	assert.Equal(t, int64(500), last.CumVolume-*last.PrevCumVolume-last.Volume, "the volume that is missing")
}
