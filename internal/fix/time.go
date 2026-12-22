package fix

import (
	"fmt"
	"time"
)

// timestampLayout is the FIX 4.4 UTCTimestamp. Parsing with it also accepts a
// fraction after the seconds.
const timestampLayout = "20060102-15:04:05"

// timeOnlyLayout is the FIX 4.4 UTCTimeOnly, the time of day without a date.
const timeOnlyLayout = "15:04:05"

// ParseTime reads a UTCTimestamp field such as TransactTime (tag 60), with or
// without a fraction of a second.
func ParseTime(value string) (time.Time, error) {
	t, err := time.Parse(timestampLayout, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%q is not a FIX UTCTimestamp", value)
	}
	return t, nil
}

// ParseTimeNear reads a UTCTimestamp or a UTCTimeOnly field. A UTCTimeOnly
// gets the date that puts it closest to ref, which should be a time from the
// same message such as SendingTime (tag 52). The clock of the receiver is no
// substitute. It gives a recorded message the date of the replay, and a
// message from just before midnight the date of the next day.
func ParseTimeNear(value string, ref time.Time) (time.Time, error) {
	if t, err := ParseTime(value); err == nil {
		return t, nil
	}
	clock, err := time.Parse(timeOnlyLayout, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%q is neither a FIX UTCTimestamp nor a UTCTimeOnly", value)
	}
	const day = 24 * time.Hour
	// time.Parse puts the time of day on the first day of year 0.
	t := ref.UTC().Truncate(day).Add(clock.Sub(clock.Truncate(day)))
	switch ahead := t.Sub(ref); {
	case ahead > day/2:
		t = t.Add(-day)
	case ahead < -day/2:
		t = t.Add(day)
	}
	return t, nil
}
