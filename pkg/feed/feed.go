// Package feed holds the JSON messages feed-processor publishes. Consumers in
// other modules import it.
//
// Prices and values are whole currency units and sizes are shares, all as
// integers. Seq is the sequence number (tag 34) of the packet a message was
// made from. Delivery is at least once. Deduplicate messages of each type by
// Symbol, Board, Seq and Time. Seq starts at 1 again when the sender restarts.
package feed

import "time"

// Sides of a trade.
const (
	// SideBuy is a trade at the best ask or above. The buyer took the offer.
	SideBuy = "B"
	// SideSell is a trade at the best bid or below. The seller hit the bid.
	SideSell = "S"
	// SideUnknown is a trade between the best prices, or before the first
	// order book.
	SideUnknown = ""
)

// Trade is one executed trade with the totals of its instrument.
type Trade struct {
	Symbol  string    `json:"symbol"`
	Board   string    `json:"board"`
	Session string    `json:"session"`
	Seq     int64     `json:"seq"`
	Time    time.Time `json:"time"`

	Price  int64  `json:"price"`
	Volume int64  `json:"volume"`
	Side   string `json:"side"`

	// CumVolume and CumValue are the totals of the day in the packet of this
	// trade. They include this trade.
	CumVolume int64 `json:"cum_volume"`
	CumValue  int64 `json:"cum_value"`
	// PrevCumVolume is the CumVolume of the trade handled before this one, and
	// null when there was none. A difference above Volume means that trades in
	// between are missing or came out of order. The volume missing so far is
	// the highest CumVolume of the day minus the Volume of every distinct
	// trade. A trade that is handled again can have another value here.
	PrevCumVolume *int64 `json:"prev_cum_volume"`

	// Open is left out while the opening price of the day is not known. High
	// and Low cover the trades the processor has seen and the extremes the
	// packets announced.
	Open int64 `json:"open,omitempty"`
	High int64 `json:"high"`
	Low  int64 `json:"low"`
}

// Quote is the best three levels of an order book. Level 1 is the best price
// of its side. A level the book does not have is left out.
type Quote struct {
	Symbol  string    `json:"symbol"`
	Board   string    `json:"board"`
	Session string    `json:"session"`
	Seq     int64     `json:"seq"`
	Time    time.Time `json:"time"`

	Bid1Px  int64 `json:"bid1_px,omitempty"`
	Bid1Qty int64 `json:"bid1_qty,omitempty"`
	Bid2Px  int64 `json:"bid2_px,omitempty"`
	Bid2Qty int64 `json:"bid2_qty,omitempty"`
	Bid3Px  int64 `json:"bid3_px,omitempty"`
	Bid3Qty int64 `json:"bid3_qty,omitempty"`

	Ask1Px  int64 `json:"ask1_px,omitempty"`
	Ask1Qty int64 `json:"ask1_qty,omitempty"`
	Ask2Px  int64 `json:"ask2_px,omitempty"`
	Ask2Qty int64 `json:"ask2_qty,omitempty"`
	Ask3Px  int64 `json:"ask3_px,omitempty"`
	Ask3Qty int64 `json:"ask3_qty,omitempty"`

	// BidTotal and AskTotal add up the sizes of the levels above.
	BidTotal int64 `json:"bid_total"`
	AskTotal int64 `json:"ask_total"`
	// LastPrice is the price of the latest trade, left out before the first.
	LastPrice int64 `json:"last_price,omitempty"`
}
