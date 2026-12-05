package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCompareStreams(t *testing.T) {
	tests := []struct {
		name    string
		primary []int
		replica []int
		want    comparison
		ok      bool
	}{
		{
			name:    "identical",
			primary: []int{1, 2, 3, 4},
			replica: []int{1, 2, 3, 4},
			want: comparison{
				primary: tally{count: 4},
				replica: tally{count: 4},
				matched: 4,
			},
			ok: true,
		},
		{
			name:    "two missing from the replica",
			primary: []int{1, 2, 3, 4, 5},
			replica: []int{1, 4, 5},
			want: comparison{
				primary: tally{count: 5},
				replica: tally{count: 3, gaps: 1},
				matched: 3,
				missing: 2,
			},
			ok: true,
		},
		{
			name:    "swapped pair in the replica",
			primary: []int{1, 2, 3, 4},
			replica: []int{1, 3, 2, 4},
			want: comparison{
				primary:     tally{count: 4},
				replica:     tally{count: 4, gaps: 1, outOfOrder: 1},
				matched:     3,
				missing:     1,
				orderBreaks: 1,
			},
			ok: false,
		},
		{
			name:    "seq repeated only in the replica",
			primary: []int{1, 2, 3},
			replica: []int{1, 2, 2, 3},
			want: comparison{
				primary:     tally{count: 3},
				replica:     tally{count: 4, duplicates: 1},
				matched:     3,
				orderBreaks: 1,
			},
			ok: false,
		},
		{
			name:    "seq the primary never had",
			primary: []int{1, 2, 3},
			replica: []int{1, 2, 3, 9},
			want: comparison{
				primary: tally{count: 3},
				replica: tally{count: 4, gaps: 1},
				matched: 3,
				extra:   1,
			},
			ok: false,
		},
		{
			name:    "gap in the primary is not missing from the replica",
			primary: []int{1, 2, 4},
			replica: []int{1, 2, 4},
			want: comparison{
				primary: tally{count: 3, gaps: 1},
				replica: tally{count: 3, gaps: 1},
				matched: 3,
			},
			ok: true,
		},
		{
			name:    "replica skips the first of two equal seqs",
			primary: []int{1, 2, 1},
			replica: []int{2, 1},
			want: comparison{
				primary: tally{count: 3, duplicates: 1},
				replica: tally{count: 2, gaps: 1, outOfOrder: 1},
				matched: 2,
				missing: 1,
			},
			ok: true,
		},
		{
			name:    "replica sorts a primary that arrived out of order",
			primary: []int{1, 3, 2},
			replica: []int{1, 2, 3},
			want: comparison{
				primary:     tally{count: 3, gaps: 1, outOfOrder: 1},
				replica:     tally{count: 3},
				matched:     2,
				missing:     1,
				orderBreaks: 1,
			},
			ok: false,
		},
		{
			name:    "one missing from the middle",
			primary: []int{1, 2, 3},
			replica: []int{1, 3},
			want: comparison{
				primary: tally{count: 3},
				replica: tally{count: 2, gaps: 1},
				matched: 2,
				missing: 1,
			},
			ok: true,
		},
		{
			name:    "simulator run twice numbers both runs from 1",
			primary: []int{1, 2, 1, 2},
			replica: []int{1, 2, 1, 2},
			want: comparison{
				primary: tally{count: 4, duplicates: 2},
				replica: tally{count: 4, duplicates: 2},
				matched: 4,
			},
			ok: true,
		},
		{
			name:    "empty replica",
			primary: []int{1, 2},
			want: comparison{
				primary: tally{count: 2},
				missing: 2,
			},
			ok: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := compareStreams(tt.primary, tt.replica)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.ok, got.ok(), "verdict")
		})
	}
}

func TestComparisonOK(t *testing.T) {
	assert.True(t, comparison{missing: 3, replica: tally{gaps: 1}}.ok(), "missing messages are allowed")
	assert.False(t, comparison{orderBreaks: 1}.ok(), "order break")
	assert.False(t, comparison{extra: 1}.ok(), "extra")
	assert.True(t, comparison{primary: tally{outOfOrder: 1}, replica: tally{outOfOrder: 1}}.ok(),
		"a replica that keeps the order of an out-of-order primary")
}
