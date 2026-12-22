package feed

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var at = time.Date(2026, 9, 28, 2, 15, 0, 120_000_000, time.UTC)

// The JSON text is the contract with the consumers. A renamed field changes
// these strings.
func TestTradeJSON(t *testing.T) {
	prev := int64(15000)
	trade := Trade{
		Symbol: "AAA", Board: "MAIN", Session: "CONT", Seq: 7, Time: at,
		Price: 25000, Volume: 300, Side: SideBuy,
		CumVolume: 15300, CumValue: 382350000, PrevCumVolume: &prev,
		Open: 24900, High: 25100, Low: 24800,
	}

	got, err := json.Marshal(trade)

	require.NoError(t, err)
	assert.Equal(t, `{"symbol":"AAA","board":"MAIN","session":"CONT","seq":7,"time":"2026-09-28T02:15:00.12Z",`+
		`"price":25000,"volume":300,"side":"B","cum_volume":15300,"cum_value":382350000,"prev_cum_volume":15000,`+
		`"open":24900,"high":25100,"low":24800}`, string(got))
}

func TestTradeJSONWithoutAPreviousTrade(t *testing.T) {
	got, err := json.Marshal(Trade{})

	require.NoError(t, err)
	assert.Contains(t, string(got), `"prev_cum_volume":null`)
	assert.Contains(t, string(got), `"side":""`)
	assert.NotContains(t, string(got), `"open"`, "an unknown opening price is not 0")
}

func TestQuoteJSONLeavesOutMissingLevels(t *testing.T) {
	quote := Quote{
		Symbol: "AAA", Board: "MAIN", Session: "CONT", Seq: 2, Time: at,
		Bid1Px: 24900, Bid1Qty: 1000, BidTotal: 1000,
	}

	got, err := json.Marshal(quote)

	require.NoError(t, err)
	assert.Equal(t, `{"symbol":"AAA","board":"MAIN","session":"CONT","seq":2,"time":"2026-09-28T02:15:00.12Z",`+
		`"bid1_px":24900,"bid1_qty":1000,"bid_total":1000,"ask_total":0}`, string(got))
}
