package multiplexer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeClock is a clock that moves only when a test advances it.
type fakeClock struct {
	at time.Time
}

func (c *fakeClock) now() time.Time { return c.at }

func (c *fakeClock) advance(d time.Duration) { c.at = c.at.Add(d) }

// step is one call on a breaker. For allow, success and failure, want is the
// value the call has to return. advance moves the clock by d and returns
// nothing.
type step struct {
	op   string
	d    time.Duration
	want bool
}

func allow(want bool) step   { return step{op: "allow", want: want} }
func success(want bool) step { return step{op: "success", want: want} }
func failure(want bool) step { return step{op: "failure", want: want} }
func advance(d time.Duration) step {
	return step{op: "advance", d: d}
}

// failures returns n failure steps that each return opened.
func failures(n int, opened bool) []step {
	steps := make([]step, n)
	for i := range steps {
		steps[i] = failure(opened)
	}
	return steps
}

const (
	testThreshold = 5
	testCooldown  = 5 * time.Second
)

// opened is the steps that open a closed breaker.
func opened() []step {
	return append(failures(testThreshold-1, false), failure(true))
}

func TestBreaker(t *testing.T) {
	cases := []struct {
		name  string
		steps []step
	}{
		{
			name:  "four failures keep it closed",
			steps: append(failures(4, false), allow(true)),
		},
		{
			name:  "the fifth failure opens it",
			steps: append(opened(), allow(false)),
		},
		{
			name: "a success clears the count",
			steps: concat(
				failures(4, false),
				[]step{success(false)},
				failures(4, false),
				[]step{allow(true)},
			),
		},
		{
			name: "an open breaker allows exactly one try at the cooldown",
			steps: concat(opened(), []step{
				advance(testCooldown - time.Millisecond),
				allow(false),
				advance(time.Millisecond),
				allow(true),
				allow(false),
			}),
		},
		{
			name: "a successful try closes it",
			steps: concat(opened(), []step{
				advance(testCooldown),
				allow(true),
				success(true),
				allow(true),
				allow(true),
			}),
		},
		{
			name: "a failed try opens it for another cooldown",
			steps: concat(opened(), []step{
				advance(testCooldown),
				allow(true),
				failure(true),
				allow(false),
				advance(testCooldown - time.Millisecond),
				allow(false),
				advance(time.Millisecond),
				allow(true),
			}),
		},
		{
			name: "failures while open change nothing",
			steps: concat(opened(), []step{
				failure(false),
				advance(testCooldown),
				allow(true),
			}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{at: time.Unix(1000, 0)}
			b := newBreaker(testThreshold, testCooldown, clock.now)
			for i, s := range tc.steps {
				var got bool
				switch s.op {
				case "allow":
					got = b.allow()
				case "success":
					got = b.success()
				case "failure":
					got = b.failure()
				case "advance":
					clock.advance(s.d)
					continue
				default:
					require.FailNow(t, "unknown step", s.op)
				}
				assert.Equal(t, s.want, got, "step %d: %s", i, s.op)
			}
		})
	}
}

func concat(parts ...[]step) []step {
	var all []step
	for _, p := range parts {
		all = append(all, p...)
	}
	return all
}
