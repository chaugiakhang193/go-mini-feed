package instrument

import "time"

// Key names an instrument on one board. The same security has a separate book
// and separate totals on every board it trades on.
type Key struct {
	SecurityID string
	Board      string
}

// Record is what a Tracker knows about one instrument.
type Record struct {
	Definition Definition
	Day        Day
}

// Definition is the part of a 35=d packet that the messages need.
type Definition struct {
	Symbol string `json:"symbol"`
	// SentAt is the SendingTime (tag 52) of the packet. It tells a repeated
	// packet from the definition of a new day.
	SentAt time.Time `json:"sent_at"`
}

// Day is what the packets since the definition said. The zero value means
// that none has come.
type Day struct {
	Book Book `json:"book"`

	Traded    bool  `json:"traded"` // the fields below are valid
	Last      int64 `json:"last"`
	CumVolume int64 `json:"cum_volume"`
	Open      int64 `json:"open"` // zero while the opening price is unknown
	High      int64 `json:"high"`
	Low       int64 `json:"low"`
}

// Level is one price level. A zero price means that the book has no such
// level.
type Level struct {
	Price int64 `json:"price"`
	Size  int64 `json:"size"`
}

// Book is both sides of an order book, the best level first.
type Book struct {
	Bids [Depth]Level `json:"bids"`
	Asks [Depth]Level `json:"asks"`
}

// Store keeps records outside the process, for the processor that is started
// next. The Trackers of all partitions share one Store and call it from their
// own goroutines.
type Store interface {
	// Load returns the record of key and whether there is one. The caller
	// waits for the answer. A Store that cannot read the record reports the
	// failure itself and returns false.
	Load(key Key) (Record, bool)
	// SaveDefinition and SaveDay take the new state of a record and return
	// without waiting for the write. Only the latest state counts.
	SaveDefinition(key Key, r Record)
	SaveDay(key Key, r Record)
}

// noStore has no records and forgets what it is given.
type noStore struct{}

func (noStore) Load(Key) (Record, bool)    { return Record{}, false }
func (noStore) SaveDefinition(Key, Record) {}
func (noStore) SaveDay(Key, Record)        {}
