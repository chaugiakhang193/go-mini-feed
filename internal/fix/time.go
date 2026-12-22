package fix

import (
	"fmt"
	"time"
)

// timestampLayout is the FIX 4.4 UTCTimestamp. Parsing with it also accepts a
// fraction after the seconds.
const timestampLayout = "20060102-15:04:05"

// ParseTime reads a UTCTimestamp field such as TransactTime (tag 60), with or
// without a fraction of a second.
func ParseTime(value string) (time.Time, error) {
	t, err := time.Parse(timestampLayout, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%q is not a FIX UTCTimestamp", value)
	}
	return t, nil
}
