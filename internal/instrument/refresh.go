package instrument

import (
	"fmt"
	"strconv"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/fix"
)

// MDEntryType (tag 269) values that the processor reads.
const (
	entryBid   = "0"
	entryOffer = "1"
	entryTrade = "2"
	entryOpen  = "4"
	entryHigh  = "7"
	entryLow   = "8"
)

// actionNew is MDUpdateAction (tag 279) 0. A refresh that changes or deletes
// single levels is not supported.
const actionNew = "0"

// Depth is the number of book levels kept per side.
const Depth = 3

// fill is one trade with the totals of the day after it.
type fill struct {
	price, size         int64
	cumVolume, cumValue int64
}

// refresh is the content of one 35=X packet. A nil book or fill means that
// the packet has no entry of that kind. A zero open, high or low means that
// the packet does not carry the price.
type refresh struct {
	key     Key
	session string
	seq     int64
	at      time.Time

	book            *Book
	fill            *fill
	open, high, low int64
}

// readRefresh reads a 35=X packet. The type of each entry (tag 269) decides
// whether the packet carries a book or a trade. The number of entries does
// not. A thin book has fewer levels, and a trade can bring up to three
// prices along.
func readRefresh(msg fix.Message) (refresh, error) {
	f := fieldReader{msg: msg}
	r := refresh{
		key:     f.key(),
		session: f.text(fix.TagTradingSessionID),
		seq:     f.integer(fix.TagMsgSeqNum),
		at:      f.transactTime(),
	}
	if f.err != nil {
		return refresh{}, f.err
	}
	entries, err := msg.Entries(fix.IncrementalEntries)
	if err != nil {
		return refresh{}, err
	}
	for i, e := range entries {
		if err := r.add(e); err != nil {
			return refresh{}, fmt.Errorf("entry %d: %w", i+1, err)
		}
	}
	if r.fill != nil {
		r.fill.cumVolume = f.integer(fix.TagTotalVolumeTraded)
		r.fill.cumValue = f.integer(fix.TagGrossTradeAmt)
	}
	return r, f.err
}

// add puts one entry into r. Entry types that the processor has no use for
// are ignored.
func (r *refresh) add(e fix.Entry) error {
	f := fieldReader{msg: e}
	if action := f.text(fix.TagMDUpdateAction); f.err == nil && action != actionNew {
		return fmt.Errorf("tag %d is %q, only %q is supported", fix.TagMDUpdateAction, action, actionNew)
	}
	kind := f.text(fix.TagMDEntryType)
	switch kind {
	case entryBid, entryOffer:
		position := f.integer(fix.TagMDEntryPositionNo)
		l := Level{Price: f.integer(fix.TagMDEntryPx), Size: f.integer(fix.TagMDEntrySize)}
		if f.err != nil {
			return f.err
		}
		if r.book == nil {
			r.book = &Book{}
		}
		side := &r.book.Bids
		if kind == entryOffer {
			side = &r.book.Asks
		}
		if position > Depth {
			return nil
		}
		if side[position-1].Price != 0 {
			return fmt.Errorf("level %d of side %s appears twice", position, kind)
		}
		side[position-1] = l
	case entryTrade:
		if r.fill != nil {
			return fmt.Errorf("a second trade in one packet")
		}
		r.fill = &fill{price: f.integer(fix.TagMDEntryPx), size: f.integer(fix.TagMDEntrySize)}
	case entryOpen:
		r.open = f.integer(fix.TagMDEntryPx)
	case entryHigh:
		r.high = f.integer(fix.TagMDEntryPx)
	case entryLow:
		r.low = f.integer(fix.TagMDEntryPx)
	}
	return f.err
}

// getter is a fix.Message or a fix.Entry.
type getter interface {
	Get(tag int) (string, bool)
}

// fieldReader reads required fields and keeps the first error. The values
// read after an error are zero.
type fieldReader struct {
	msg getter
	err error
}

func (f *fieldReader) key() Key {
	return Key{SecurityID: f.text(fix.TagSecurityID), Board: f.text(fix.TagMarketSegmentID)}
}

func (f *fieldReader) text(tag int) string {
	if f.err != nil {
		return ""
	}
	v, ok := f.msg.Get(tag)
	if !ok {
		f.err = fmt.Errorf("tag %d is missing", tag)
	}
	return v
}

// integer reads a whole number above zero. Prices, sizes, positions and
// sequence numbers all start at 1.
func (f *fieldReader) integer(tag int) int64 {
	v := f.text(tag)
	if f.err != nil {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		f.err = fmt.Errorf("tag %d is %q, want a whole number above 0", tag, v)
		return 0
	}
	return n
}

func (f *fieldReader) time(tag int) time.Time {
	v := f.text(tag)
	if f.err != nil {
		return time.Time{}
	}
	t, err := fix.ParseTime(v)
	if err != nil {
		f.err = fmt.Errorf("tag %d: %w", tag, err)
	}
	return t
}

// transactTime reads tag 60. A packet may carry only the time of day there.
// The date then comes from its SendingTime.
func (f *fieldReader) transactTime() time.Time {
	sent := f.time(fix.TagSendingTime)
	v := f.text(fix.TagTransactTime)
	if f.err != nil {
		return time.Time{}
	}
	t, err := fix.ParseTimeNear(v, sent)
	if err != nil {
		f.err = fmt.Errorf("tag %d: %w", fix.TagTransactTime, err)
	}
	return t
}
