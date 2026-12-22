// Package feedtraps reproduces common mistakes in reading market data next to
// the code of the processor, on the same bytes. The functions here are wrong
// on purpose. Nothing outside this package calls them.
package feedtraps

import (
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
)

// CountClassify takes a 35=X packet with six entries for an order book of
// three levels per side and anything else for a trade. It is right as long as
// every book is full.
func CountClassify(msg fix.Message) string {
	entries, err := msg.Entries(fix.IncrementalEntries)
	if err != nil {
		return ""
	}
	if len(entries) == 6 {
		return "book"
	}
	return "trade"
}

// ClockDate puts a time of day on the date of the clock of the receiver. It
// is right as long as every message is handled on the day it was sent.
func ClockDate(value string, now time.Time) (time.Time, error) {
	clock, err := time.Parse("15:04:05", value)
	if err != nil {
		return time.Time{}, err
	}
	year, month, day := now.UTC().Date()
	return time.Date(year, month, day, clock.Hour(), clock.Minute(), clock.Second(), clock.Nanosecond(), time.UTC), nil
}

// TotalFromMemory reports the day's volume from what the receiver has added
// up itself. It is right as long as no packet is lost.
type TotalFromMemory struct{ sum int64 }

// Add counts one trade and returns the total.
func (t *TotalFromMemory) Add(volume int64) int64 {
	t.sum += volume
	return t.sum
}
