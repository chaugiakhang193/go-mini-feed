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
	}{
		{
			name:    "identical",
			primary: []int{1, 2, 3, 4},
			replica: []int{1, 2, 3, 4},
			want: comparison{
				primary: tally{count: 4},
				replica: tally{count: 4},
			},
		},
		{
			name:    "two missing from the replica",
			primary: []int{1, 2, 3, 4, 5},
			replica: []int{1, 4, 5},
			want: comparison{
				primary: tally{count: 5},
				replica: tally{count: 3, gaps: 1},
				missing: 2,
			},
		},
		{
			name:    "swapped pair in the replica",
			primary: []int{1, 2, 3, 4},
			replica: []int{1, 3, 2, 4},
			want: comparison{
				primary:     tally{count: 4},
				replica:     tally{count: 4, gaps: 1, outOfOrder: 1},
				orderBreaks: 1,
			},
		},
		{
			name:    "repeated seq in the replica",
			primary: []int{1, 2, 3},
			replica: []int{1, 2, 2, 3},
			want: comparison{
				primary: tally{count: 3},
				replica: tally{count: 4, duplicates: 1},
			},
		},
		{
			name:    "seq the primary never had",
			primary: []int{1, 2, 3},
			replica: []int{1, 2, 3, 9},
			want: comparison{
				primary: tally{count: 3},
				replica: tally{count: 4, gaps: 1},
				extra:   1,
			},
		},
		{
			name:    "gap in the primary is not missing from the replica",
			primary: []int{1, 2, 4},
			replica: []int{1, 2, 4},
			want: comparison{
				primary: tally{count: 3, gaps: 1},
				replica: tally{count: 3, gaps: 1},
			},
		},
		{
			name:    "empty replica",
			primary: []int{1, 2},
			want: comparison{
				primary: tally{count: 2},
				missing: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, compareStreams(tt.primary, tt.replica))
		})
	}
}

func TestComparisonOK(t *testing.T) {
	assert.True(t, comparison{missing: 3, replica: tally{gaps: 1}}.ok(), "missing packets are allowed")
	assert.False(t, comparison{replica: tally{outOfOrder: 1}}.ok(), "out of order")
	assert.False(t, comparison{extra: 1}.ok(), "extra")
	assert.True(t, comparison{primary: tally{outOfOrder: 1}}.ok(), "only the replica is judged")
}
