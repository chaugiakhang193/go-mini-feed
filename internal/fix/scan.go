package fix

import (
	"bytes"
	"strconv"
)

// Scan returns the value of the first field of raw with the given tag. It
// reads no further than that field, allocates nothing and checks nothing else
// about raw. The value aliases raw.
//
// The tag is compared from the start of a field. The start is the first byte
// of raw or the byte after a SOH. A search for "48=" anywhere in raw would
// also match inside "148=". A field without its SOH is cut off and does not
// count.
func Scan(raw []byte, tag int) (value []byte, ok bool) {
	var digits [20]byte
	want := strconv.AppendInt(digits[:0], int64(tag), 10)
	for len(raw) > 0 {
		end := bytes.IndexByte(raw, SOH)
		if end < 0 {
			return nil, false
		}
		field := raw[:end]
		if len(field) > len(want) && field[len(want)] == '=' && bytes.Equal(field[:len(want)], want) {
			return field[len(want)+1:], true
		}
		raw = raw[end+1:]
	}
	return nil, false
}
