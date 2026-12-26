package main

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGaps(t *testing.T) {
	tests := []struct {
		name string
		seqs []uint64
		want uint64
	}{
		{"empty", nil, 0},
		{"no gap", []uint64{1, 2, 3}, 0},
		{"gap at the end", []uint64{1, 2, 5}, 2},
		{"gap at the start", []uint64{3, 4}, 2},
		{"two gaps", []uint64{1, 3, 6}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, gaps(tt.seqs))
		})
	}
}

const procTable = `   sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode ref pointer drops
 3740: 3600007F:0035 00000000:0000 07 00000000:00000000 00:00000000 00000000   989        0 1908 2 0000000000000000 0
  117: 0100007F:A1B2 00000000:0000 07 00000000:0001F600 00:00000000 00000000  1000        0 52731 2 0000000000000000 4321
`

func TestUDPDrops(t *testing.T) {
	tests := []struct {
		name  string
		port  int
		want  uint64
		found bool
	}{
		{"lab socket", 0xA1B2, 4321, true},
		{"other socket", 0x35, 0, true},
		{"no socket", 0x1234, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			drops, found, err := udpDrops(strings.NewReader(procTable), tt.port)

			require.NoError(t, err)
			assert.Equal(t, tt.found, found)
			assert.Equal(t, tt.want, drops)
		})
	}
}

func TestParseSeq(t *testing.T) {
	seq, err := parseSeq([]byte("seq=42"))
	require.NoError(t, err)
	assert.Equal(t, uint64(42), seq)

	_, err = parseSeq([]byte("42"))
	assert.Error(t, err)
}

func TestBalanced(t *testing.T) {
	tests := []struct {
		name string
		r    result
		want bool
	}{
		{"every datagram counted", result{sent: 100, published: 60, unpublished: 5, appDropped: 20, kernelDropped: 10, unread: 5}, true},
		{"one datagram missing", result{sent: 100, published: 60, unpublished: 5, appDropped: 20, kernelDropped: 10, unread: 4}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, balanced(tt.r))
		})
	}
}

func TestHeld(t *testing.T) {
	tests := []struct {
		name string
		r    result
		want uint64
	}{
		{"one datagram lost at the stop", result{listenerRead: 2544, read: 2543}, 1},
		{"drops counted by the gateway", result{listenerRead: 100, read: 70, appDropped: 30}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, held(tt.r))
		})
	}
}

func TestLineWithoutTheKernelTable(t *testing.T) {
	line := result{sent: 3, published: 3}.line(options{scenario: scenarioSlow, listener: listenerDrops})

	assert.Contains(t, line, " kernel_dropped=unknown ")
	assert.Contains(t, line, " balanced=unknown ")
}

func TestStopCancelsThePauseBetweenDatagrams(t *testing.T) {
	o := options{
		scenario:  scenarioStop,
		listener:  listenerDrops,
		rate:      1,
		count:     3,
		queue:     10,
		rcvbuf:    65536,
		drain:     time.Second,
		stopAfter: 100 * time.Millisecond,
	}
	started := time.Now()
	r, err := run(o)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), r.sent)
	assert.Less(t, time.Since(started), time.Second)
}

func TestWaitingListenerLeavesTheLossToTheKernel(t *testing.T) {
	o := options{
		scenario: scenarioSlow,
		listener: listenerWaits,
		rate:     5000,
		count:    2000,
		delay:    2 * time.Millisecond,
		queue:    10,
		rcvbuf:   4096,
		drain:    time.Second,
	}
	r, err := run(o)
	require.NoError(t, err)
	assert.Zero(t, r.appDropped)
	assert.NotZero(t, r.gaps)
	if r.kernelKnown {
		assert.NotZero(t, r.kernelDropped)
	}
}

func TestValidateRejectsAnUnknownListener(t *testing.T) {
	err := options{scenario: scenarioSlow, listener: "sleeps", rate: 1, count: 1, queue: 1, rcvbuf: 1}.validate()

	assert.ErrorContains(t, err, "-listener")
}
