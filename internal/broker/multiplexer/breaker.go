package multiplexer

import "time"

// breakerState is one of the three states of a breaker.
type breakerState int

const (
	closed breakerState = iota
	open
	halfOpen
)

// breaker stops the calls to a replica that keeps failing. It counts the
// failures in a row. When the count reaches threshold the breaker opens, and
// allow returns false until cooldown has passed. It then lets one call
// through. The result of that call closes the breaker again or opens it for
// another cooldown.
//
// A breaker has no lock and no goroutine. Only the goroutine that publishes to
// its replica calls it.
type breaker struct {
	threshold int
	cooldown  time.Duration
	now       func() time.Time

	state    breakerState
	failures int
	openedAt time.Time
}

// newBreaker returns a closed breaker. now reads the clock. Tests pass a fake
// one.
func newBreaker(threshold int, cooldown time.Duration, now func() time.Time) *breaker {
	return &breaker{threshold: threshold, cooldown: cooldown, now: now}
}

// allow reports whether the next call may go to the replica. An open breaker
// whose cooldown has passed turns half-open and allows one call. A half-open
// breaker refuses the calls that follow until that one reports its result.
func (b *breaker) allow() bool {
	switch b.state {
	case closed:
		return true
	case open:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.state = halfOpen
		return true
	default:
		return false
	}
}

// success records a call that worked. It clears the failure count and closes
// a half-open breaker. It reports whether the breaker closed.
func (b *breaker) success() (closedAgain bool) {
	b.failures = 0
	if b.state != halfOpen {
		return false
	}
	b.state = closed
	return true
}

// failure records a call that failed. It reports whether the breaker opened.
// A closed breaker opens at threshold failures in a row. A half-open breaker
// opens at once. An open breaker stays as it is.
func (b *breaker) failure() (opened bool) {
	switch b.state {
	case closed:
		b.failures++
		if b.failures < b.threshold {
			return false
		}
	case open:
		return false
	}
	b.state = open
	b.openedAt = b.now()
	return true
}
